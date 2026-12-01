package com.philosophers.philosopher;

import com.philosophers.common.EventType;
import com.philosophers.common.PhilosopherEvent;
import com.philosophers.monitor.ForkConflictVerifier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Faux moniteur : garde les événements en mémoire.
 * Il ne renvoie pas d'horloge (-1) : la seule synchronisation des horloges entre philosophes
 * passe alors par le superviseur, c'est ce qu'on veut tester.
 */
class RecordingMonitor extends MonitorClient {

    private final List<PhilosopherEvent> events = Collections.synchronizedList(new ArrayList<>());

    RecordingMonitor() {
        super(null, null);
    }

    @Override
    public long send(PhilosopherEvent event) {
        events.add(event);
        return -1;
    }

    /** Les événements dans l'ordre où ils sont arrivés. */
    List<PhilosopherEvent> inArrivalOrder() {
        synchronized (events) {
            return new ArrayList<>(events);
        }
    }

    /** Les événements dans l'ordre du moniteur : (lamport, philosopherId). */
    List<PhilosopherEvent> inLamportOrder() {
        List<PhilosopherEvent> sorted = new ArrayList<>(events);
        sorted.sort(Comparator.comparingLong(PhilosopherEvent::lamport)
                .thenComparingInt(PhilosopherEvent::philosopherId));
        return sorted;
    }

    /** Rejoue les événements dans l'ordre de Lamport à travers le vrai vérificateur du moniteur. */
    int violationsInLamportOrder() {
        ForkConflictVerifier verifier = new ForkConflictVerifier();
        inLamportOrder().forEach(verifier::onEvent);
        return verifier.getViolations().size();
    }

    /** Nombre de repas terminés (DONE) par philosophe. */
    Map<Integer, Integer> mealsPerPhilosopher() {
        Map<Integer, Integer> meals = new TreeMap<>();
        synchronized (events) {
            for (PhilosopherEvent e : events) {
                if (e.type() == EventType.DONE) {
                    meals.merge(e.philosopherId(), 1, Integer::sum);
                }
            }
        }
        return meals;
    }
}
