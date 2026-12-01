package com.philosophers.monitor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.philosophers.common.EventType;
import com.philosophers.common.PhilosopherEvent;
import java.util.List;
import org.junit.jupiter.api.Test;

class ForkConflictVerifierTest {

    private static PhilosopherEvent event(int id, EventType type, List<Integer> forks) {
        return new PhilosopherEvent(id, type, 1, 0, forks, null, "LOCKED");
    }

    @Test
    void neighborsEatingTogetherShareAForkAndAreAViolation() {
        ForkConflictVerifier verifier = new ForkConflictVerifier();
        verifier.onEvent(event(0, EventType.EATING, List.of(0, 1)));
        verifier.onEvent(event(1, EventType.EATING, List.of(1, 2)));

        assertEquals(1, verifier.getViolations().size());
        Violation v = verifier.getViolations().get(0);
        assertEquals(1, v.fork());
        assertEquals(0, v.firstPhilosopher());
        assertEquals(1, v.secondPhilosopher());
    }

    @Test
    void philosophersWithoutCommonForkAreNotAViolation() {
        ForkConflictVerifier verifier = new ForkConflictVerifier();
        verifier.onEvent(event(0, EventType.EATING, List.of(0, 1)));
        verifier.onEvent(event(2, EventType.EATING, List.of(2, 3)));

        assertTrue(verifier.getViolations().isEmpty());
    }

    @Test
    void sequentialMealsAreNotAViolation() {
        ForkConflictVerifier verifier = new ForkConflictVerifier();
        verifier.onEvent(event(0, EventType.EATING, List.of(0, 1)));
        verifier.onEvent(event(0, EventType.DONE, List.of(0, 1)));
        verifier.onEvent(event(1, EventType.EATING, List.of(1, 2)));

        assertTrue(verifier.getViolations().isEmpty());
    }
}
