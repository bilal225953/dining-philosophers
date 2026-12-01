package com.philosophers.monitor;

import com.philosophers.common.EventType;
import com.philosophers.common.LamportClock;
import com.philosophers.common.PhilosopherEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/** Reçoit les événements, les stocke, met à jour les statistiques et lance le vérificateur. */
@Service
public class MonitorService {

    private static final Logger log = LoggerFactory.getLogger(MonitorService.class);

    /** Statistiques d'un philosophe, mises à jour à chaque événement reçu. */
    private static class Stats {
        EventType last;
        List<Integer> forks = List.of();
        int meals;
        int waits;
        long hungrySince;
        long totalWaitMs;
        long maxWaitMs;
    }

    private final EventRepository repository;
    private final LamportClock clock;
    private final ForkConflictVerifier verifier = new ForkConflictVerifier();
    // TreeMap : les philosophes sont affichés par identifiant croissant
    private final Map<Integer, Stats> stats = new TreeMap<>();
    // mode du dernier événement reçu (SPOILED, NAIVE, ...), null tant que rien n'est reçu
    private String mode;

    public MonitorService(EventRepository repository, LamportClock clock) {
        this.repository = repository;
        this.clock = clock;
    }

    /**
     * Traite un événement et renvoie la valeur de l'horloge du moniteur.
     * Le philosophe fusionne cette valeur dans son horloge (max + 1).
     * synchronized : un seul événement est traité à la fois, ce qui donne un ordre d'arrivée net.
     */
    public synchronized long receive(PhilosopherEvent event) {
        // un événement renvoyé deux fois (même requestId) est ignoré
        if (event.requestId() != null && repository.existsByRequestId(event.requestId())) {
            log.warn("Événement déjà reçu, ignoré : {}", event.requestId());
            return clock.get();
        }
        long monitorTime = clock.receive(event.lamport());
        if (event.mode() != null) {
            mode = event.mode();
        }
        repository.save(new EventEntity(event));
        updateStats(event);
        verifier.onEvent(event);
        log.info("P{} {} lamport={} forks={}",
                event.philosopherId(), event.type(), event.lamport(), event.forks());
        return monitorTime;
    }

    private void updateStats(PhilosopherEvent event) {
        Stats s = stats.computeIfAbsent(event.philosopherId(), id -> new Stats());
        s.last = event.type();
        s.forks = event.forks() == null ? List.of() : event.forks();
        switch (event.type()) {
            case HUNGRY -> s.hungrySince = event.timestamp();
            case EATING -> {
                // si le HUNGRY correspondant a été perdu, on ne compte pas cette attente
                if (s.hungrySince > 0) {
                    long wait = event.timestamp() - s.hungrySince;
                    s.waits++;
                    s.totalWaitMs += wait;
                    s.maxWaitMs = Math.max(s.maxWaitMs, wait);
                    s.hungrySince = 0;
                }
            }
            case DONE -> s.meals++;
            default -> {
                // FINISHED : rien de plus
            }
        }
    }

    public synchronized List<PhilosopherView> philosophers() {
        List<PhilosopherView> views = new ArrayList<>();
        for (Map.Entry<Integer, Stats> entry : stats.entrySet()) {
            Stats s = entry.getValue();
            long average = s.waits == 0 ? 0 : s.totalWaitMs / s.waits;
            views.add(new PhilosopherView(entry.getKey(), label(s.last), s.forks,
                    s.meals, average, s.maxWaitMs));
        }
        return views;
    }

    private static String label(EventType type) {
        return switch (type) {
            case HUNGRY -> "a faim";
            case EATING -> "mange";
            case DONE -> "réfléchit";
            case FINISHED -> "fin";
        };
    }

    /** Ordre de service : les philosophes dans l'ordre de leurs événements EATING (lamport, id). */
    public List<Integer> serviceOrder() {
        return repository.findByTypeOrderByLamportAscPhilosopherIdAsc(EventType.EATING).stream()
                .map(EventEntity::getPhilosopherId)
                .toList();
    }

    public List<EventEntity> lastEvents() {
        return repository.findTop20ByOrderByLamportDescPhilosopherIdDesc();
    }

    public synchronized String mode() {
        return mode;
    }

    public List<Violation> violations() {
        return verifier.getViolations();
    }
}
