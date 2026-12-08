package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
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
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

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
    private final List<String[]> philosopherArgs = new ArrayList<>();
    private final Map<Integer, Thread> loops = new HashMap<>();
    private int[] ports;
    private HttpServer fakeMonitor;

    @AfterEach
    void tearDown() {
        Faults.mode = Faults.Mode.NONE;
        loops.values().forEach(Thread::interrupt);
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
    private void startPhilosophers(int n, int meals, String think, String eat, int faultyId, String... extra)
            throws IOException {
        int monitorPort = startFakeMonitor();
        ports = new int[n];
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
            for (String option : extra) {
                args.add(option.replace("{id}", String.valueOf(id)));
            }
            philosopherArgs.add(args.toArray(String[]::new));
            SpringApplicationBuilder app = id == faultyId
                    ? new SpringApplicationBuilder(PhilosopherApplication.class, Faults.class)
                    : new SpringApplicationBuilder(PhilosopherApplication.class);
            contexts.add(app.run(philosopherArgs.get(id)));
        }
    }

    /** Démarre toutes les boucles en même temps : tout le monde a faim dès le départ. */
    private void startLoops() {
        for (int id = 0; id < contexts.size(); id++) {
            startLoop(id);
        }
    }

    private void startLoop(int id) {
        Thread loop = new Thread(contexts.get(id).getBean(PhilosopherLoop.class)::run, "loop-P" + id);
        loops.put(id, loop);
        loop.start();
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

        // sans le profil "chaos", les routes d'injection de pannes n'existent pas
        HttpClientErrorException notFound = assertThrows(HttpClientErrorException.class, () -> new RestTemplate()
                .postForObject("http://localhost:" + ports[0] + "/admin/drop-rate?p=0.3", null, String.class));
        assertEquals(404, notFound.getStatusCode().value());
    }

    // ===================== persistance des jetons (H2 sur fichier) =====================

    /** Lit dans le fichier H2 de P2 (application arrêtée) la ligne de la fourchette F2. */
    private static String tokenRowInFile(Path db, int fork) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:h2:file:" + db);
             ResultSet row = c.createStatement().executeQuery(
                     "select seq, status, sent_to from fork_tokens where fork_id = " + fork)) {
            assertTrue(row.next(), "la base de P2 connaît F" + fork);
            return row.getString("status") + " seq=" + row.getLong("seq") + " to=P" + row.getInt("sent_to");
        }
    }

    /**
     * Consigne : arrêter puis redémarrer P2 pendant qu'il a donné son jeton. Chaque philosophe a sa
     * base H2 sur fichier. P2 relancé (même port, même fichier) recharge son état : il ne recrée pas F2.
     * Tout le monde finit, sans violation, et à la fin chaque fourchette a exactement un jeton.
     */
    @Test
    void restartedPhilosopherReloadsItsTokensFromItsH2File(@TempDir Path dir) throws Exception {
        startPhilosophers(5, 20, "5-20", "5-20", -1,
                "--spring.datasource.url=jdbc:h2:file:" + dir + "/philosopher-{id};WRITE_DELAY=0");
        startLoops();
        TokenNode p2 = contexts.get(2).getBean(TokenNode.class);

        // attendre le moment où P2 réfléchit après avoir donné F2
        long deadline = System.currentTimeMillis() + 20_000;
        while (!("THINKING".equals(p2.snapshot().state()) && !p2.snapshot().tokens().containsKey(2))) {
            assertTrue(System.currentTimeMillis() < deadline, "P2 finit par donner F2");
            Thread.sleep(1);
        }
        loops.get(2).interrupt();
        contexts.get(2).close();   // arrêt de P2 : son état en mémoire est perdu, son fichier reste
        String saved = tokenRowInFile(dir.resolve("philosopher-2"), 2);
        System.out.println("[persistance] base de P2 à l'arrêt, F2 : " + saved);
        assertTrue(saved.startsWith("IN_TRANSIT"), "P2 sait qu'il a donné F2 : " + saved);
        long givenSeq = Long.parseLong(saved.replaceAll(".*seq=(\\d+).*", "$1"));

        Thread.sleep(1000);   // les autres continuent ; leurs messages pour P2 attendent (retry, remise en file)
        contexts.set(2, new SpringApplicationBuilder(PhilosopherApplication.class).run(philosopherArgs.get(2)));
        Long f2 = contexts.get(2).getBean(TokenNode.class).snapshot().tokens().get(2);
        assertTrue(f2 == null || f2 > givenSeq, "P2 relancé ne recrée pas F2 (seq 0) : " + f2);
        startLoop(2);

        assertTrue(waitAllFinished(5, 60_000), "P2 relancé et les autres finissent leurs repas");
        assertEquals(0, monitor.violationsInLamportOrder());
        assertEquals(0, violationsInArrivalOrder());
        // au calme, chaque fourchette a exactement un jeton : ni perdu, ni dupliqué
        deadline = System.currentTimeMillis() + 5000;
        while (!oneTokenPerFork() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertTrue(oneTokenPerFork(), "un jeton par fourchette à la fin");
    }

    private boolean oneTokenPerFork() {
        int[] holders = new int[5];
        for (ConfigurableApplicationContext ctx : contexts) {
            ctx.getBean(TokenNode.class).snapshot().tokens().keySet().forEach(f -> holders[f]++);
        }
        return java.util.Arrays.stream(holders).allMatch(h -> h == 1);
    }

    private int violationsInArrivalOrder() {
        com.philosophers.monitor.ForkConflictVerifier verifier = new com.philosophers.monitor.ForkConflictVerifier();
        monitor.inArrivalOrder().forEach(verifier::onEvent);
        return verifier.getViolations().size();
    }

    // ===================== injection de pannes (profil chaos) =====================

    /**
     * Consigne : 30 % des messages perdus, 200 repas, zéro violation. Les 5 philosophes ont le profil
     * "chaos" ; on règle la perte par la vraie route POST /admin/drop-rate. Une moitié des pertes
     * supprime le message, l'autre supprime la réponse (message traité, donc renvoyé en double).
     */
    @Test
    void thirtyPercentOfLostMessagesStillGive200MealsWithoutViolation() throws Exception {
        startPhilosophers(5, 40, "0-2", "0-2", -1, "--spring.profiles.active=chaos");
        RestTemplate http = new RestTemplate();
        for (int port : ports) {
            http.postForObject("http://localhost:" + port + "/admin/drop-rate?p=0.3", null, String.class);
        }
        startLoops();

        assertTrue(waitAllFinished(5, 100_000), "les 5 philosophes finissent malgré les pertes");
        assertEquals(200, sum(monitor.mealsPerPhilosopher()));
        assertEquals(0, monitor.violationsInLamportOrder());

        long received = 0;
        long lostRequests = 0;
        long lostReplies = 0;
        for (ConfigurableApplicationContext ctx : contexts) {
            Chaos.State state = ctx.getBean(Chaos.class).state();
            received += state.received();
            lostRequests += state.lostRequests();
            lostReplies += state.lostReplies();
        }
        System.out.printf("[chaos] %d messages reçus, %d perdus avant traitement, %d réponses perdues (%.0f %%)%n",
                received, lostRequests, lostReplies, 100.0 * (lostRequests + lostReplies) / received);
        assertTrue(lostRequests > 0 && lostReplies > 0, "des messages et des réponses ont été perdus");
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
