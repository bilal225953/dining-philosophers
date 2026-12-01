package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.philosophers.common.EventType;
import com.philosophers.common.PhilosopherEvent;
import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

/**
 * Mode TOKEN de bout en bout, avec le vrai transport HTTP : 5 applications philosophe
 * complètes (Spring Boot, Tomcat, RestTemplate, Resilience4j) lancées dans la JVM du test,
 * sur des ports libres. Eureka est remplacé par une liste fixe d'adresses (simple discovery).
 * Un faux moniteur HTTP enregistre les événements, rejoués ensuite dans l'ordre de Lamport
 * à travers le vrai vérificateur du moniteur.
 */
@Timeout(120)
class TokenHttpTest {

    private final List<ConfigurableApplicationContext> contexts = new ArrayList<>();
    private final RecordingMonitor monitor = new RecordingMonitor();
    private final AtomicInteger finished = new AtomicInteger();
    private HttpServer fakeMonitor;

    @AfterEach
    void tearDown() {
        Faults.mode = Faults.Mode.NONE;
        contexts.forEach(ConfigurableApplicationContext::close);
        if (fakeMonitor != null) {
            fakeMonitor.stop(0);
        }
    }

    // ===================== installation =====================

    /**
     * Pannes injectées dans UN philosophe (classe ajoutée à son seul contexte, sans annotation
     * pour ne pas être trouvée par le scan des autres) :
     *  - SLOW : chaque message reçu attend 1,2 s avant d'être traité (délai de lecture du client : 0,5 s) ;
     *  - DOWN : chaque message reçu est refusé (503), comme un service arrêté. L'état du philosophe
     *    est conservé, comme un processus suspendu puis relancé.
     */
    static class Faults {
        enum Mode { NONE, SLOW, DOWN }

        static volatile Mode mode = Mode.NONE;

        @Bean
        FilterRegistrationBean<Filter> faultFilter() {
            Filter filter = (request, response, chain) -> {
                if (mode == Mode.SLOW) {
                    try {
                        Thread.sleep(1200);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                } else if (mode == Mode.DOWN) {
                    ((HttpServletResponse) response).sendError(503, "arrêté");
                    return;
                }
                chain.doFilter(request, response);
            };
            FilterRegistrationBean<Filter> registration = new FilterRegistrationBean<>(filter);
            registration.addUrlPatterns("/protocol/request", "/protocol/token", "/protocol/release");
            return registration;
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    /** Faux moniteur : POST /events enregistre l'événement et répond -1 (pas d'horloge du moniteur). */
    private int startFakeMonitor() throws IOException {
        ObjectMapper json = new ObjectMapper();
        fakeMonitor = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        fakeMonitor.createContext("/events", exchange -> {
            PhilosopherEvent event = json.readValue(exchange.getRequestBody(), PhilosopherEvent.class);
            monitor.send(event);
            if (event.type() == EventType.FINISHED) {
                finished.incrementAndGet();
            }
            byte[] body = "-1".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        fakeMonitor.start();
        return fakeMonitor.getAddress().getPort();
    }

    /** Lance n philosophes TOKEN (sans démarrer leur boucle). faultyId reçoit l'injection de pannes (-1 : aucun). */
    private void startPhilosophers(int n, int meals, String think, String eat, int faultyId) throws IOException {
        int monitorPort = startFakeMonitor();
        int[] ports = new int[n];
        for (int id = 0; id < n; id++) {
            ports[id] = freePort();
        }
        for (int id = 0; id < n; id++) {
            List<String> args = new ArrayList<>(List.of(
                    "--server.port=" + ports[id],
                    "--philosopher.id=" + id,
                    "--philosopher.count=" + n,
                    "--philosopher.meals=" + meals,
                    "--philosopher.mode=TOKEN",
                    "--philosopher.think-ms.min=" + think.split("-")[0],
                    "--philosopher.think-ms.max=" + think.split("-")[1],
                    "--philosopher.eat-ms.min=" + eat.split("-")[0],
                    "--philosopher.eat-ms.max=" + eat.split("-")[1],
                    "--philosopher.autostart=false",
                    "--philosopher.unavailable-wait-ms=200",
                    "--philosopher.read-timeout-ms=500",
                    "--resilience4j.circuitbreaker.configs.default.wait-duration-in-open-state=1s",
                    "--eureka.client.enabled=false",
                    "--spring.main.banner-mode=off",
                    // les retry et fallback sont vérifiés par les métriques : inutile d'inonder la console
                    "--logging.level.com.philosophers.philosopher=ERROR",
                    "--logging.level.org.springframework.cloud.loadbalancer=ERROR",
                    "--spring.cloud.discovery.client.simple.instances.monitor-service[0].uri=http://localhost:"
                            + monitorPort));
            // "Eureka" : les adresses de tous les philosophes, avec leur metadata philosopherId
            for (int k = 0; k < n; k++) {
                args.add("--spring.cloud.discovery.client.simple.instances.philosopher-service[" + k
                        + "].uri=http://localhost:" + ports[k]);
                args.add("--spring.cloud.discovery.client.simple.instances.philosopher-service[" + k
                        + "].metadata.philosopherId=" + k);
            }
            SpringApplicationBuilder app = id == faultyId
                    ? new SpringApplicationBuilder(PhilosopherApplication.class, Faults.class)
                    : new SpringApplicationBuilder(PhilosopherApplication.class);
            contexts.add(app.run(args.toArray(String[]::new)));
        }
    }

    /** Démarre toutes les boucles en même temps : tout le monde a faim dès le départ. */
    private void startLoops() {
        for (ConfigurableApplicationContext ctx : contexts) {
            new Thread(ctx.getBean(PhilosopherLoop.class)::run).start();
        }
    }

    private boolean waitAllFinished(int n, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (finished.get() < n && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        return finished.get() == n;
    }

    private static int sum(Map<Integer, Integer> meals) {
        return meals.values().stream().mapToInt(Integer::intValue).sum();
    }

    // ===================== tests =====================

    @Test
    void fivePhilosophersOverHttpEat200MealsWithoutViolation() throws Exception {
        startPhilosophers(5, 40, "0-2", "0-2", -1);

        startLoops();

        assertTrue(waitAllFinished(5, 60_000), "les 5 philosophes finissent : pas d'interblocage");
        assertEquals(200, sum(monitor.mealsPerPhilosopher()));
        assertEquals(0, monitor.violationsInLamportOrder());
    }

    /**
     * P2 devient lent (3 s), puis s'arrête (3 s), puis revient.
     * Attendu : retry et fallback chez ses voisins, circuit "peer-2" ouvert, mais pas les circuits
     * vers les autres philosophes ; puis reprise : tout le monde finit ses repas, sans violation.
     */
    @Test
    void slowThenStoppedPhilosopherIsRetriedThenEveryoneResumes() throws Exception {
        startPhilosophers(5, 15, "5-20", "5-20", 2);
        startLoops();
        Thread.sleep(500);

        Faults.mode = Faults.Mode.SLOW;
        Thread.sleep(3000);

        Faults.mode = Faults.Mode.DOWN;
        boolean circuitToP2Opened = false;
        for (int i = 0; i < 60; i++) {   // 3 s
            circuitToP2Opened |= anyCircuit("peer-2", CircuitBreaker.State.OPEN);
            Thread.sleep(50);
        }
        // P1 envoie aussi à P0 et P3 : leurs circuits sont restés fermés
        CircuitBreakerRegistry p1Circuits = contexts.get(1).getBean(CircuitBreakerRegistry.class);
        assertEquals(CircuitBreaker.State.CLOSED, p1Circuits.circuitBreaker("peer-0").getState());
        assertEquals(CircuitBreaker.State.CLOSED, p1Circuits.circuitBreaker("peer-3").getState());

        Faults.mode = Faults.Mode.NONE;
        assertTrue(waitAllFinished(5, 60_000), "après le retour de P2, tout le monde finit");

        assertTrue(circuitToP2Opened, "le circuit vers P2 s'est ouvert");
        long retriedThenFallback = 0;
        for (int id : new int[] {0, 1, 3, 4}) {
            Retry.Metrics metrics = contexts.get(id).getBean(RetryRegistry.class).retry("peer").getMetrics();
            retriedThenFallback += metrics.getNumberOfFailedCallsWithRetryAttempt();
        }
        assertTrue(retriedThenFallback > 0, "des envois ont épuisé leurs essais (fallback, message remis en file)");
        assertEquals(75, sum(monitor.mealsPerPhilosopher()));
        assertEquals(0, monitor.violationsInLamportOrder());
    }

    /** Vrai si, chez au moins un autre philosophe, le circuit nommé est dans cet état. */
    private boolean anyCircuit(String name, CircuitBreaker.State state) {
        for (int id : new int[] {0, 1, 3, 4}) {
            CircuitBreakerRegistry registry = contexts.get(id).getBean(CircuitBreakerRegistry.class);
            if (registry.find(name).map(cb -> cb.getState() == state).orElse(false)) {
                return true;
            }
        }
        return false;
    }
}
