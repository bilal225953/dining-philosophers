package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkRequest;
import com.philosophers.common.LamportClock;
import com.philosophers.philosopher.PhilosopherProperties.Mode;
import com.philosophers.philosopher.PhilosopherProperties.Range;
import com.philosophers.supervisor.ForkService;
import com.philosophers.supervisor.SupervisorProperties;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Étape 4 : les failles des modes naive et unsafe, reproduites de façon fiable,
 * puis leur correction par le mode locked.
 *
 * Chaque test a un @Timeout et chaque attente un délai maximum : un interblocage
 * ne peut pas bloquer la suite de tests.
 */
@Timeout(30)
class SupervisorModesTest {

    private static final Range FAST = new Range(0, 2);
    private static final int[][] NEIGHBOR_FORKS = {{0, 1}, {1, 2}, {2, 3}, {3, 4}, {4, 0}};

    private static ForkService supervisor(SupervisorProperties.Mode mode, long unsafeDelayMs) {
        return new ForkService(new SupervisorProperties(mode, 5, unsafeDelayMs, 3000), new LamportClock());
    }

    private static PhilosopherProperties props(int id, Mode mode, long naivePauseMs) {
        return Table.props(id, 5, 1, mode, FAST, FAST, naivePauseMs);
    }

    /** Lance acquire() pour chaque philosophe donné, tous en même temps (CountDownLatch). */
    private static List<Future<?>> acquireTogether(ExecutorService pool, List<ForkStrategy> strategies, int... ids) {
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        for (int id : ids) {
            futures.add(pool.submit(() -> {
                start.await();
                strategies.get(id).acquire(NEIGHBOR_FORKS[id]);
                return null;
            }));
        }
        start.countDown();
        return futures;
    }

    private static boolean completes(Future<?> future, long ms) throws Exception {
        try {
            future.get(ms, TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException e) {
            return false;
        }
    }

    // ===================== NAIVE =====================

    /**
     * Superviseur naive dont le GET attend que P0 et P1 aient tous les deux vérifié F1
     * avant de répondre : on force l'entrelacement "vérifier, vérifier, prendre, prendre".
     */
    private static ForkService naiveRaceOnF1(List<ForkStrategy> strategies, ExecutorService pool) throws Exception {
        ForkService service = supervisor(SupervisorProperties.Mode.NAIVE, 0);
        CyclicBarrier bothChecked = new CyclicBarrier(2);
        SupervisorClient client = new InProcessSupervisor(service) {
            @Override
            public ForkReply check(int fork, ForkRequest request) {
                ForkReply reply = super.check(fork, request);
                if (fork == 1) {
                    try {
                        bothChecked.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException | BrokenBarrierException | TimeoutException e) {
                        throw new IllegalStateException(e);
                    }
                }
                return reply;
            }
        };
        for (int id = 0; id < 5; id++) {
            strategies.add(new NaiveForkStrategy(props(id, Mode.NAIVE, 0), client, new LamportClock()));
        }
        // P0 veut F0 puis F1, P1 veut F1 puis F2 : ils se disputent F1
        for (Future<?> f : acquireTogether(pool, strategies, 0, 1)) {
            assertTrue(completes(f, 5000), "les deux philosophes obtiennent leurs fourchettes");
        }
        return service;
    }

    @Test
    void demonstratesNaiveDoubleAssignment() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            ForkService service = naiveRaceOnF1(new ArrayList<>(), pool);
            // les deux acquire() ont réussi : P0 tient (F0, F1) et P1 tient (F1, F2) en même temps.
            // F1 a été attribuée deux fois. Le superviseur ne garde que le dernier preneur.
            assertTrue(service.ownerOf(1) == 0 || service.ownerOf(1) == 1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void demonstratesNaiveReleaseByNonOwner() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<ForkStrategy> strategies = new ArrayList<>();
            ForkService service = naiveRaceOnF1(strategies, pool);
            int owner = service.ownerOf(1);
            int other = owner == 0 ? 1 : 0;

            // "other" croit tenir F1 mais le superviseur l'a donnée à "owner". Il la rend quand même :
            strategies.get(other).release(NEIGHBOR_FORKS[other]);

            // accepté sans contrôle : F1 est libre alors que "owner" est encore en train de manger
            assertEquals(-1, service.ownerOf(1));
            assertTrue(service.check(1, new ForkRequest(2, List.of(1), 0)).success());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void demonstratesNaiveDeadlock() throws Exception {
        ForkService service = supervisor(SupervisorProperties.Mode.NAIVE, 0);
        InProcessSupervisor client = new InProcessSupervisor(service);
        List<ForkStrategy> strategies = new ArrayList<>();
        for (int id = 0; id < 5; id++) {
            // pause de 300 ms entre la 1re et la 2e fourchette : chacun a le temps de prendre sa 1re
            strategies.add(new NaiveForkStrategy(props(id, Mode.NAIVE, 300), client, new LamportClock()));
        }
        ExecutorService pool = Executors.newFixedThreadPool(5);
        try {
            List<Future<?>> futures = acquireTogether(pool, strategies, 0, 1, 2, 3, 4);

            Thread.sleep(1500);
            for (Future<?> f : futures) {
                assertFalse(f.isDone(), "personne n'obtient ses deux fourchettes");
            }
            for (int i = 0; i < 5; i++) {
                assertEquals(i, service.ownerOf(i), "Pi tient Fi et attend F(i+1)");
            }
        } finally {
            pool.shutdownNow();   // interrompt les attentes : le test ne reste jamais bloqué
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    // ===================== UNSAFE =====================

    @Test
    void demonstratesUnsafeDoubleAssignmentUnderSimultaneousRequests() throws Exception {
        // 200 ms entre "vérifier" et "réserver" : les deux requêtes simultanées voient F1 libre
        InProcessSupervisor client = new InProcessSupervisor(supervisor(SupervisorProperties.Mode.UNSAFE, 200));
        List<ForkStrategy> strategies = new ArrayList<>();
        for (int id = 0; id < 5; id++) {
            strategies.add(new PairForkStrategy(props(id, Mode.UNSAFE, 0), client, new LamportClock()));
        }
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<?>> futures = acquireTogether(pool, strategies, 0, 1);
            // les deux obtiennent leur paire, donc F1 deux fois
            assertTrue(completes(futures.get(0), 2000));
            assertTrue(completes(futures.get(1), 2000));
        } finally {
            pool.shutdownNow();
        }
    }

    // ===================== LOCKED : corrections =====================

    @Test
    void lockedPreventsDoubleAssignment() throws Exception {
        InProcessSupervisor client = new InProcessSupervisor(supervisor(SupervisorProperties.Mode.LOCKED, 200));
        List<ForkStrategy> strategies = new ArrayList<>();
        for (int id = 0; id < 5; id++) {
            strategies.add(new PairForkStrategy(props(id, Mode.LOCKED, 0), client, new LamportClock()));
        }
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<?>> futures = acquireTogether(pool, strategies, 0, 1);
            Thread.sleep(500);
            // un seul obtient F1, l'autre attend
            assertEquals(1, futures.stream().filter(Future::isDone).count());

            int winner = futures.get(0).isDone() ? 0 : 1;
            int loser = 1 - winner;
            strategies.get(winner).release(NEIGHBOR_FORKS[winner]);
            // dès que le gagnant rend ses fourchettes, l'autre mange à son tour
            assertTrue(completes(futures.get(loser), 2000));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void lockedRefusesReleaseByNonOwner() throws Exception {
        ForkService service = supervisor(SupervisorProperties.Mode.LOCKED, 0);
        InProcessSupervisor client = new InProcessSupervisor(service);
        ForkStrategy p0 = new PairForkStrategy(props(0, Mode.LOCKED, 0), client, new LamportClock());
        ForkStrategy p1 = new PairForkStrategy(props(1, Mode.LOCKED, 0), client, new LamportClock());

        p0.acquire(NEIGHBOR_FORKS[0]);
        p1.release(NEIGHBOR_FORKS[1]);   // P1 ne tient rien : refusé

        assertEquals(0, service.ownerOf(1));
    }

    @Test
    void lockedPreventsDeadlock() throws Exception {
        InProcessSupervisor client = new InProcessSupervisor(supervisor(SupervisorProperties.Mode.LOCKED, 0));
        List<ForkStrategy> strategies = new ArrayList<>();
        for (int id = 0; id < 5; id++) {
            strategies.add(new PairForkStrategy(props(id, Mode.LOCKED, 0), client, new LamportClock()));
        }
        // même départ simultané que demonstratesNaiveDeadlock, mais chacun mange 20 ms puis rend
        ExecutorService pool = Executors.newFixedThreadPool(5);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 5; i++) {
                int id = i;
                futures.add(pool.submit(() -> {
                    start.await();
                    strategies.get(id).acquire(NEIGHBOR_FORKS[id]);
                    Thread.sleep(20);
                    strategies.get(id).release(NEIGHBOR_FORKS[id]);
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                assertTrue(completes(f, 5000), "tout le monde finit par manger");
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Famine résiduelle en mode locked : 5 philosophes mangent sans fin pendant 3 secondes.
     * Le verrou empêche la double attribution et l'interblocage, mais pas l'injustice :
     * rien ne garantit que chacun mange autant que les autres.
     */
    @Test
    void measuresResidualStarvationWithLocked() throws InterruptedException {
        Table table = new Table(SupervisorProperties.Mode.LOCKED, 0, Mode.LOCKED, 5, 0,
                new Range(0, 2), new Range(5, 10), 0);

        List<Thread> threads = Collections.synchronizedList(new ArrayList<>());
        for (PhilosopherLoop loop : table.loops) {
            Thread t = new Thread(loop::run);
            threads.add(t);
            t.start();
        }
        Thread.sleep(3000);
        threads.forEach(Thread::interrupt);
        for (Thread t : threads) {
            t.join(2000);
        }

        Map<Integer, Integer> meals = table.monitor.mealsPerPhilosopher();
        int min = meals.values().stream().mapToInt(Integer::intValue).min().orElse(0);
        int max = meals.values().stream().mapToInt(Integer::intValue).max().orElse(0);
        System.out.printf("[famine locked] repas par philosophe en 3 s : %s, écart max - min = %d (%.0f %%)%n",
                meals, max - min, 100.0 * (max - min) / Math.max(1, max));

        assertEquals(5, meals.size(), "chacun a mangé au moins une fois");
        assertEquals(0, table.monitor.violationsInLamportOrder());
    }
}
