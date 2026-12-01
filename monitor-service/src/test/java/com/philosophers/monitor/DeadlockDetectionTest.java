package com.philosophers.monitor;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DeadlockDetectionTest {

    private static PhilosopherView view(int id, String state) {
        return new PhilosopherView(id, state, List.of(id, (id + 1) % 3), 0, 0, 0);
    }

    @Test
    void everyoneHungryWithOneForkIsADeadlock() {
        List<PhilosopherView> philosophers = List.of(view(0, "a faim"), view(1, "a faim"), view(2, "a faim"));
        Map<Integer, List<Integer>> held = Map.of(0, List.of(0), 1, List.of(1), 2, List.of(2));

        assertTrue(DashboardController.isDeadlock(philosophers, held));
    }

    @Test
    void someoneEatingIsNotADeadlock() {
        List<PhilosopherView> philosophers = List.of(view(0, "mange"), view(1, "a faim"), view(2, "a faim"));
        Map<Integer, List<Integer>> held = Map.of(0, List.of(0, 1), 2, List.of(2));

        assertFalse(DashboardController.isDeadlock(philosophers, held));
    }

    @Test
    void noSupervisorStateIsNotADeadlock() {
        List<PhilosopherView> philosophers = List.of(view(0, "a faim"), view(1, "a faim"));

        assertFalse(DashboardController.isDeadlock(philosophers, Map.of()));
    }
}
