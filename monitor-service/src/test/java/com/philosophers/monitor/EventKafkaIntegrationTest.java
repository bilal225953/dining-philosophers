package com.philosophers.monitor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.philosophers.common.EventType;
import com.philosophers.common.PhilosopherEvent;
import com.philosophers.common.Topics;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

/**
 * Le moniteur complet avec le transport KAFKA, sur un Kafka embarqué : les événements publiés sur
 * philosopher-events arrivent dans la base, y compris ceux envoyés pendant que le moniteur est arrêté.
 */
@SpringBootTest(properties = {
        "eureka.client.enabled=false",
        "monitor.transport=KAFKA",
        "monitor.kafka-group=test-monitor"})
@EmbeddedKafka(partitions = 1, topics = Topics.EVENTS, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@Timeout(60)
class EventKafkaIntegrationTest {

    @Autowired
    MonitorService monitorService;
    @Autowired
    KafkaListenerEndpointRegistry registry;
    @Autowired
    EmbeddedKafkaBroker broker;

    private KafkaTemplate<String, Object> producer;

    @BeforeEach
    void setUp() {
        Map<String, Object> config = Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        producer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config, new StringSerializer(), new JsonSerializer<>()));
    }

    @AfterEach
    void tearDown() {
        registry.getListenerContainers().forEach(c -> {
            if (!c.isRunning()) {
                c.start();
            }
        });
        producer.destroy();
    }

    private void publish(int philosopher, EventType type, long lamport, String requestId) {
        PhilosopherEvent event = new PhilosopherEvent(philosopher, type, lamport, System.currentTimeMillis(),
                List.of(philosopher, philosopher + 1), requestId, "TOKEN");
        producer.send(Topics.EVENTS, String.valueOf(philosopher), event);
    }

    private PhilosopherView view(int philosopher) {
        return monitorService.philosophers().stream().filter(v -> v.id() == philosopher).findFirst().orElse(null);
    }

    @Test
    void eventsPublishedOnTheTopicReachTheMonitor() throws Exception {
        publish(0, EventType.HUNGRY, 1, "k-0-h");
        publish(0, EventType.EATING, 2, "k-0-e");
        publish(0, EventType.DONE, 3, "k-0-d");
        // un doublon (même requestId) est ignoré, comme en HTTP : Kafka livre au moins une fois
        publish(0, EventType.DONE, 3, "k-0-d");

        long deadline = System.currentTimeMillis() + 20_000;
        while ((view(0) == null || view(0).meals() < 1) && System.currentTimeMillis() < deadline) {
            TimeUnit.MILLISECONDS.sleep(50);
        }

        assertEquals(1, view(0).meals());
        assertEquals("réfléchit", view(0).state());
        assertTrue(monitorService.violations().isEmpty());
    }

    @Test
    void eventsSentWhileTheMonitorIsStoppedAreConsumedWhenItComesBack() throws Exception {
        registry.getListenerContainers().forEach(c -> c.stop());
        publish(1, EventType.HUNGRY, 10, "b-1-h");
        publish(1, EventType.EATING, 11, "b-1-e");
        publish(1, EventType.DONE, 12, "b-1-d");
        producer.flush();
        TimeUnit.MILLISECONDS.sleep(500);
        assertEquals(null, view(1), "moniteur arrêté : rien n'est arrivé");

        registry.getListenerContainers().forEach(c -> c.start());

        long deadline = System.currentTimeMillis() + 20_000;
        while ((view(1) == null || view(1).meals() < 1) && System.currentTimeMillis() < deadline) {
            TimeUnit.MILLISECONDS.sleep(50);
        }
        assertEquals(1, view(1).meals(), "les événements gardés par Kafka sont consommés à la reprise");
    }
}
