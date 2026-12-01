package com.philosophers.supervisor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkRequest;
import com.philosophers.common.LamportClock;
import com.philosophers.supervisor.SupervisorProperties.Mode;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Règles du superviseur dans chaque mode, sans HTTP. */
@Timeout(10)
class ForkServiceTest {

    private static ForkService service(Mode mode) {
        return new ForkService(new SupervisorProperties(mode, 5, 200), new LamportClock());
    }

    private static ForkRequest req(int philosopher, long lamport, Integer... forks) {
        return new ForkRequest(philosopher, List.of(forks), lamport);
    }

    // ---------- horloge de Lamport ----------

    @Test
    void lamportIsMaxPlusOneAndReplyCarriesTheSupervisorClock() {
        ForkService s = service(Mode.LOCKED);

        ForkReply first = s.takePair(req(0, 10, 0, 1));
        assertEquals(11, first.lamport());          // max(0, 10) + 1

        ForkReply second = s.takePair(req(2, 3, 2, 3));
        assertEquals(12, second.lamport());         // max(11, 3) + 1 : l'horloge ne recule jamais
    }

    @Test
    void takeAfterReleaseAlwaysRepliesWithAHigherClockThanTheRelease() {
        ForkService s = service(Mode.LOCKED);
        s.takePair(req(0, 1, 0, 1));
        ForkReply release = s.releasePair(req(0, 50, 0, 1));
        // P1 a une horloge très en retard (2) mais sa réservation vient après la libération
        ForkReply take = s.takePair(req(1, 2, 1, 2));

        assertTrue(take.success());
        assertTrue(take.lamport() > release.lamport());
    }

    // ---------- locked ----------

    @Test
    void lockedTakePairIsAllOrNothing() {
        ForkService s = service(Mode.LOCKED);
        assertTrue(s.takePair(req(0, 1, 0, 1)).success());

        // P1 veut F1 (prise) et F2 (libre) : refusé, et F2 n'est pas réservée pour autant
        assertFalse(s.takePair(req(1, 1, 1, 2)).success());
        assertEquals(-1, s.ownerOf(2));
    }

    @Test
    void lockedReleaseChecksTheOwner() {
        ForkService s = service(Mode.LOCKED);
        s.takePair(req(0, 1, 0, 1));

        assertFalse(s.release(1, req(2, 1, 1)).success());
        assertFalse(s.releasePair(req(1, 1, 0, 1)).success());
        assertEquals(0, s.ownerOf(1));

        assertTrue(s.releasePair(req(0, 1, 0, 1)).success());
        assertEquals(-1, s.ownerOf(1));
    }

    @Test
    void lockedTakePairUnderSimultaneousRequestsGivesTheForkOnce() throws Exception {
        ForkService s = service(Mode.LOCKED);
        assertEquals(1, simultaneousTakePairs(s));
    }

    // ---------- naive et unsafe ----------

    @Test
    void naiveTakeGivesAForkThatIsAlreadyTaken() {
        ForkService s = service(Mode.NAIVE);
        assertTrue(s.take(1, req(0, 1, 1)).success());
        assertTrue(s.take(1, req(1, 1, 1)).success());   // aucun contrôle
        assertEquals(1, s.ownerOf(1));
    }

    @Test
    void naiveReleaseAcceptsANonOwner() {
        ForkService s = service(Mode.NAIVE);
        s.take(1, req(0, 1, 1));
        assertTrue(s.release(1, req(3, 1, 1)).success());
        assertEquals(-1, s.ownerOf(1));
    }

    @Test
    void unsafeTakePairUnderSimultaneousRequestsGivesTheForkTwice() throws Exception {
        ForkService s = service(Mode.UNSAFE);
        assertEquals(2, simultaneousTakePairs(s));
    }

    /** P0 (F0, F1) et P1 (F1, F2) demandent en même temps. Renvoie le nombre de réservations accordées. */
    private static int simultaneousTakePairs(ForkService s) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<ForkReply> p0 = pool.submit(() -> {
                start.await();
                return s.takePair(req(0, 1, 0, 1));
            });
            Future<ForkReply> p1 = pool.submit(() -> {
                start.await();
                return s.takePair(req(1, 1, 1, 2));
            });
            start.countDown();
            int granted = 0;
            for (Future<ForkReply> f : List.of(p0, p1)) {
                if (f.get(5, TimeUnit.SECONDS).success()) {
                    granted++;
                }
            }
            return granted;
        } finally {
            pool.shutdownNow();
        }
    }

    // ---------- état et ordre de service ----------

    @Test
    void stateShowsOwnersAndServiceOrder() {
        ForkService s = service(Mode.LOCKED);
        s.takePair(req(3, 1, 3, 4));
        s.takePair(req(0, 1, 0, 1));
        s.finished(req(0, 1));

        assertEquals("locked", s.state().mode());
        assertEquals(java.util.Arrays.asList(0, 0, null, 3, 3), s.state().owners());
        assertEquals(List.of(3, 0), s.state().servedOrder());
    }
}
