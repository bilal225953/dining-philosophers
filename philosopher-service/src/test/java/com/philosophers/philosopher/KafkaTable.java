package com.philosophers.philosopher;

import com.philosophers.common.EventType;
import com.philosophers.common.PhilosopherEvent;
import com.philosophers.common.Topics;
import com.philosophers.monitor.ForkConflictVerifier;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.support.serializer.JsonDeserializer;

/**
 * Outils des tests Kafka embarqué : lance des philosophes (applications Spring complètes, transport
 * KAFKA) et joue le rôle du moniteur en lisant le topic philosopher-events.
 */
class KafkaTable implements AutoCloseable {

    final RecordingMonitor events = new RecordingMonitor();
    final AtomicInteger finished = new AtomicInteger();
    private final List<ConfigurableApplicationContext> contexts = new ArrayList<>();
    private final String brokers;
    private volatile boolean running = true;
    private Thread reader;

    KafkaTable(String brokers) {
        this.brokers = brokers;
    }

    /** Lance un philosophe (sans démarrer sa boucle). */
    void startPhilosopher(int id, int count, int meals, String mode, String think, String eat) throws IOException {
        List<String> args = new ArrayList<>(List.of(
                "--server.port=" + freePort(),
                "--philosopher.id=" + id,
                "--philosopher.count=" + count,
                "--philosopher.meals=" + meals,
                "--philosopher.mode=" + mode,
                "--philosopher.transport=KAFKA",
                "--philosopher.think-ms.min=" + think.split("-")[0],
                "--philosopher.think-ms.max=" + think.split("-")[1],
                "--philosopher.eat-ms.min=" + eat.split("-")[0],
                "--philosopher.eat-ms.max=" + eat.split("-")[1],
                "--philosopher.autostart=false",
                "--philosopher.poll-ms=20",
                "--spring.kafka.bootstrap-servers=" + brokers,
                "--eureka.client.enabled=false",
                "--spring.main.banner-mode=off",
                "--logging.level.root=WARN"));
        contexts.add(new SpringApplicationBuilder(PhilosopherApplication.class).run(args.toArray(String[]::new)));
    }

    /** Lance le vrai superviseur dans la même JVM (transport KAFKA). */
    void startSupervisor(String mode, int count) {
        contexts.add(new SpringApplicationBuilder(com.philosophers.supervisor.SupervisorApplication.class).run(
                "--server.port=0",
                "--supervisor.mode=" + mode,
                "--supervisor.count=" + count,
                "--supervisor.transport=KAFKA",
                "--spring.kafka.bootstrap-servers=" + brokers,
                "--eureka.client.enabled=false",
                "--spring.main.banner-mode=off",
                "--logging.level.root=WARN"));
    }

    /** Toutes les boucles démarrent en même temps : tout le monde a faim dès le départ. */
    void startLoops() {
        for (ConfigurableApplicationContext ctx : contexts) {
            if (ctx.getBeanNamesForType(PhilosopherLoop.class).length > 0) {
                new Thread(ctx.getBean(PhilosopherLoop.class)::run).start();
            }
        }
    }

    /** Le "moniteur" du test : lit philosopher-events dans l'ordre d'arrivée du topic. */
    void startMonitorReader() {
        reader = new Thread(() -> {
            JsonDeserializer<PhilosopherEvent> values = new JsonDeserializer<>(PhilosopherEvent.class, false);
            values.addTrustedPackages("com.philosophers.common");
            try (KafkaConsumer<String, PhilosopherEvent> consumer = new KafkaConsumer<>(Map.of(
                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                    ConsumerConfig.GROUP_ID_CONFIG, "test-monitor-" + UUID.randomUUID(),
                    ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"), new StringDeserializer(), values)) {
                consumer.subscribe(List.of(Topics.EVENTS));
                while (running) {
                    consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                        events.send(record.value());
                        if (record.value().type() == EventType.FINISHED) {
                            finished.incrementAndGet();
                        }
                    });
                }
            }
        }, "test-monitor");
        reader.start();
    }

    boolean waitAllFinished(int n, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (finished.get() < n && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        return finished.get() == n;
    }

    int totalMeals() {
        Map<Integer, Integer> meals = events.mealsPerPhilosopher();
        return meals.values().stream().mapToInt(Integer::intValue).sum();
    }

    /** Violations vues par le vrai vérificateur du moniteur, dans l'ordre d'arrivée dans le topic. */
    int violationsInArrivalOrder() {
        ForkConflictVerifier verifier = new ForkConflictVerifier();
        events.inArrivalOrder().forEach(verifier::onEvent);
        return verifier.getViolations().size();
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    @Override
    public void close() throws InterruptedException {
        running = false;
        if (reader != null) {
            reader.join(5000);
        }
        contexts.forEach(ConfigurableApplicationContext::close);
    }
}
