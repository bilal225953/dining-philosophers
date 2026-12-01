package com.philosophers.monitor;

import java.util.List;

/** Une ligne du tableau de bord : l'état d'un philosophe. */
public record PhilosopherView(
        int id,
        String state,
        List<Integer> forks,
        int meals,
        long averageWaitMs,
        long maxWaitMs) {
}
