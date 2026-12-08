package com.philosophers.philosopher;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Mesure de l'équité pour les tests : repas par philosophe pendant une durée fixe, et écart entre eux. */
final class Fairness {

    private Fairness() {
    }

    /** Lance les boucles sans fin pendant durationMs, puis les interrompt. Renvoie les repas de chacun. */
    static Map<Integer, Integer> mealsDuring(List<PhilosopherLoop> loops, RecordingMonitor monitor, long durationMs)
            throws InterruptedException {
        List<Thread> threads = new ArrayList<>();
        for (PhilosopherLoop loop : loops) {
            Thread t = new Thread(loop::run);
            threads.add(t);
            t.start();
        }
        Thread.sleep(durationMs);
        threads.forEach(Thread::interrupt);
        for (Thread t : threads) {
            t.join(2000);
        }
        return monitor.mealsPerPhilosopher();
    }

    /**
     * Chauffe la JVM (compilation à la volée) avant une comparaison : sans cela, le premier mode mesuré
     * tourne à froid et sert jusqu'à deux fois moins de repas (mesuré : 261 contre 532 pour NEIGHBOR).
     */
    static void warmUp() throws InterruptedException {
        Table locked = new Table(com.philosophers.supervisor.SupervisorProperties.Mode.LOCKED, 0,
                PhilosopherProperties.Mode.LOCKED, 5, 0, new PhilosopherProperties.Range(0, 2),
                new PhilosopherProperties.Range(5, 10), 0);
        mealsDuring(locked.loops, locked.monitor, 1500);
        TokenTable token = new TokenTable(5, 0, new PhilosopherProperties.Range(0, 2),
                new PhilosopherProperties.Range(5, 10), ForkAssignment.Assignment.NEIGHBOR);
        mealsDuring(token.loops, token.monitor, 1500);
        token.network.stop();
    }

    /** Écart (max - min) / max, en pourcentage. */
    static double spreadPercent(Map<Integer, Integer> meals) {
        int min = meals.values().stream().mapToInt(Integer::intValue).min().orElse(0);
        int max = meals.values().stream().mapToInt(Integer::intValue).max().orElse(0);
        return 100.0 * (max - min) / Math.max(1, max);
    }

    static int total(Map<Integer, Integer> meals) {
        return meals.values().stream().mapToInt(Integer::intValue).sum();
    }
}
