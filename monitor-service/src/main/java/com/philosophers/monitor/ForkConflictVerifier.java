package com.philosophers.monitor;

import com.philosophers.common.PhilosopherEvent;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Vérificateur : suit qui mange en ce moment et avec quelles fourchettes.
 * Dès qu'un philosophe passe EATING alors qu'un autre mange déjà avec une
 * fourchette commune, on enregistre une violation.
 */
public class ForkConflictVerifier {

    // philosophe -> fourchettes qu'il utilise tant qu'il est en train de manger
    private final Map<Integer, List<Integer>> eating = new HashMap<>();
    private final List<Violation> violations = new ArrayList<>();

    public synchronized void onEvent(PhilosopherEvent event) {
        switch (event.type()) {
            case EATING -> {
                for (Map.Entry<Integer, List<Integer>> other : eating.entrySet()) {
                    if (other.getKey() == event.philosopherId()) {
                        continue;
                    }
                    for (int fork : event.forks()) {
                        if (other.getValue().contains(fork)) {
                            violations.add(new Violation(
                                    other.getKey(), event.philosopherId(), fork, event.lamport()));
                        }
                    }
                }
                eating.put(event.philosopherId(), event.forks());
            }
            case DONE, FINISHED -> eating.remove(event.philosopherId());
            default -> {
                // HUNGRY : rien à vérifier
            }
        }
    }

    public synchronized List<Violation> getViolations() {
        return List.copyOf(violations);
    }
}
