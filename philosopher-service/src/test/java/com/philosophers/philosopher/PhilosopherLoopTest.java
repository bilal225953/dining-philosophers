package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.philosophers.common.EventType;
import com.philosophers.common.LamportClock;
import com.philosophers.common.PhilosopherEvent;
import com.philosophers.common.RequestMessage;
import com.philosophers.philosopher.ForkAssignment.Assignment;
import com.philosophers.philosopher.PhilosopherProperties.Mode;
import com.philosophers.philosopher.PhilosopherProperties.Range;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

/** Boucle du philosophe testée avec un faux moniteur et une fausse stratégie (Mockito). */
class PhilosopherLoopTest {

    private MonitorClient monitor;
    private ForkStrategy strategy;
    private LamportClock clock;

    @BeforeEach
    void setUp() {
        monitor = mock(MonitorClient.class);
        strategy = mock(ForkStrategy.class);
        clock = new LamportClock();
    }

    private PhilosopherLoop loopFor(int id, int count, int meals) {
        // durées de 1 ms pour que le test soit rapide
        PhilosopherProperties props = new PhilosopherProperties(
                id, count, meals, new Range(1, 1), new Range(1, 1), Mode.SPOILED, 1, 0, 1);
        ForkAssignment assignment = new ForkAssignment(props, Assignment.NEIGHBOR);
        return new PhilosopherLoop(props, strategy, assignment, monitor, clock);
    }

    private List<PhilosopherEvent> sentEvents(int expectedCount) {
        ArgumentCaptor<PhilosopherEvent> captor = ArgumentCaptor.forClass(PhilosopherEvent.class);
        verify(monitor, times(expectedCount)).send(captor.capture());
        return captor.getAllValues();
    }

    @Test
    void sendsHungryEatingDoneForEachMealThenFinished() {
        loopFor(2, 5, 3).run();

        List<PhilosopherEvent> events = sentEvents(3 * 3 + 1);
        List<EventType> expected = List.of(
                EventType.HUNGRY, EventType.EATING, EventType.DONE,
                EventType.HUNGRY, EventType.EATING, EventType.DONE,
                EventType.HUNGRY, EventType.EATING, EventType.DONE,
                EventType.FINISHED);
        assertEquals(expected, events.stream().map(PhilosopherEvent::type).toList());
        assertTrue(events.stream().allMatch(e -> e.philosopherId() == 2));
    }

    @Test
    void eventsCarryTheNeighborForksAndAUniqueRequestId() {
        loopFor(4, 5, 1).run();

        List<PhilosopherEvent> events = sentEvents(4);
        // philosophe 4 sur 5 : F4 et F0
        assertEquals(List.of(4, 0), events.get(0).forks());
        assertEquals(4, events.stream().map(PhilosopherEvent::requestId).distinct().count());
    }

    @Test
    void lamportClockIncreasesAtEachEvent() {
        loopFor(0, 5, 2).run();

        List<PhilosopherEvent> events = sentEvents(7);
        for (int i = 1; i < events.size(); i++) {
            assertTrue(events.get(i).lamport() > events.get(i - 1).lamport());
        }
    }

    @Test
    void monitorClockIsMergedIntoLocalClock() {
        // le moniteur répond toujours 100 : l'événement suivant doit dépasser 100
        when(monitor.send(any())).thenReturn(100L);

        loopFor(0, 5, 1).run();

        List<PhilosopherEvent> events = sentEvents(4);
        assertEquals(1, events.get(0).lamport());
        assertTrue(events.get(1).lamport() > 100);
    }

    @Test
    void monitorFailureDoesNotStopThePhilosopher() {
        when(monitor.send(any())).thenReturn(-1L);

        loopFor(0, 5, 2).run();

        sentEvents(7);
    }

    @Test
    void acquiresBeforeEatingAndReleasesAfterDone() throws InterruptedException {
        loopFor(1, 5, 1).run();

        int[] forks = {1, 2};
        InOrder order = inOrder(monitor, strategy);
        order.verify(monitor).send(org.mockito.ArgumentMatchers.argThat(e -> e.type() == EventType.HUNGRY));
        order.verify(strategy).acquire(forks);
        order.verify(monitor).send(org.mockito.ArgumentMatchers.argThat(e -> e.type() == EventType.EATING));
        // DONE part avant la libération, pour que le moniteur ne voie pas de fausse violation
        order.verify(monitor).send(org.mockito.ArgumentMatchers.argThat(e -> e.type() == EventType.DONE));
        order.verify(strategy).release(forks);
        order.verify(monitor).send(org.mockito.ArgumentMatchers.argThat(e -> e.type() == EventType.FINISHED));
        order.verify(strategy).finished();
    }

    @Test
    void interruptedPhilosopherStopsWithoutFinished() {
        Thread.currentThread().interrupt();

        loopFor(0, 5, 3).run();

        // le flag d'interruption est restauré, et aucun événement FINISHED n'est parti
        assertTrue(Thread.interrupted());
        verify(monitor, never()).send(org.mockito.ArgumentMatchers.argThat(e -> e.type() == EventType.FINISHED));
    }

    @Test
    void infiniteModeKeepsRunningUntilInterrupted() throws InterruptedException {
        PhilosopherLoop loop = loopFor(0, 5, 0);
        Thread thread = new Thread(loop::run);
        thread.start();
        Thread.sleep(100);
        thread.interrupt();
        thread.join(2000);

        assertTrue(!thread.isAlive());
        // 100 ms avec des étapes de 1 ms : bien plus que 10 événements, jamais de FINISHED
        verify(monitor, never()).send(org.mockito.ArgumentMatchers.argThat(e -> e.type() == EventType.FINISHED));
    }

    @Test
    void forkAssignmentNeighborAndRotating() {
        PhilosopherProperties props = new PhilosopherProperties(
                1, 5, 10, new Range(1, 1), new Range(1, 1), Mode.SPOILED, 1, 0, 1);

        ForkAssignment neighbor = new ForkAssignment(props, Assignment.NEIGHBOR);
        assertArrayEquals(new int[] {1, 2}, neighbor.forksFor(1));
        assertArrayEquals(new int[] {1, 2}, neighbor.forksFor(7));

        // ROTATING, N=5, i=1 : le voisin passe par 2, 3, 4, 0 puis revient à 2
        ForkAssignment rotating = new ForkAssignment(props, Assignment.ROTATING);
        assertArrayEquals(new int[] {1, 2}, rotating.forksFor(1));
        assertArrayEquals(new int[] {1, 3}, rotating.forksFor(2));
        assertArrayEquals(new int[] {1, 4}, rotating.forksFor(3));
        assertArrayEquals(new int[] {1, 0}, rotating.forksFor(4));
        assertArrayEquals(new int[] {1, 2}, rotating.forksFor(5));
    }

    /** LEAST_CONTENDED : P1 garde F1 et prend la fourchette la moins demandée de sa file ; égalité : la plus petite. */
    @Test
    void forkAssignmentLeastContendedCountsTheRequestsInTheQueue() {
        PhilosopherProperties props = new PhilosopherProperties(
                1, 5, 10, new Range(1, 1), new Range(1, 1), Mode.TOKEN, 1, 0, 1);
        TokenNode node = new TokenNode(1, 5, new LamportClock(), (to, message) -> { });
        ForkAssignment leastContended = new ForkAssignment(props, Assignment.LEAST_CONTENDED, node);

        // file vide : tout vaut 0, la plus petite autre que F1 est F0
        assertArrayEquals(new int[] {1, 0}, leastContended.forksFor(1));

        // demandes : F0 x2, F4 x2, F2 x1, F3 x1 -> F2 et F3 à égalité, on prend F2
        node.deliver(new RequestMessage("a", 0, 5, List.of(0, 4)));
        node.deliver(new RequestMessage("b", 4, 6, List.of(4, 0)));
        node.deliver(new RequestMessage("c", 2, 7, List.of(2, 3)));
        node.processPending();
        assertArrayEquals(new int[] {1, 2}, leastContended.forksFor(2));

        // une demande de plus pour F2 : F3 devient la moins demandée
        node.deliver(new RequestMessage("d", 3, 8, List.of(3, 2)));
        node.deliver(new RequestMessage("e", 2, 9, List.of(2, 0)));
        node.processPending();
        assertArrayEquals(new int[] {1, 3}, leastContended.forksFor(3));
    }

    @Test
    void leastContendedNeedsTheTokenProtocol() {
        PhilosopherProperties props = new PhilosopherProperties(
                1, 5, 10, new Range(1, 1), new Range(1, 1), Mode.LOCKED, 1, 0, 1);
        assertThrows(IllegalStateException.class, () -> new ForkAssignment(props, Assignment.LEAST_CONTENDED));
    }
}
