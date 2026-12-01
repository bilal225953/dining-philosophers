package com.philosophers.philosopher;

import com.philosophers.common.EventType;
import com.philosophers.common.LamportClock;
import com.philosophers.common.PhilosopherEvent;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * La vie du philosophe : réfléchir, avoir faim, manger, recommencer.
 * Chaque changement d'état est affiché dans la console et envoyé au moniteur.
 */
@Component
public class PhilosopherLoop {

    private static final Logger log = LoggerFactory.getLogger(PhilosopherLoop.class);

    private final PhilosopherProperties props;
    private final ForkStrategy strategy;
    private final ForkAssignment assignment;
    private final MonitorClient monitor;
    private final LamportClock clock;

    public PhilosopherLoop(PhilosopherProperties props, ForkStrategy strategy,
                           ForkAssignment assignment, MonitorClient monitor, LamportClock clock) {
        this.props = props;
        this.strategy = strategy;
        this.assignment = assignment;
        this.monitor = monitor;
        this.clock = clock;
    }

    /** Boucle principale. S'arrête après philosopher.meals repas (0 = jamais) ou si le thread est interrompu. */
    public void run() {
        int id = props.id();
        try {
            for (int meal = 1; props.meals() == 0 || meal <= props.meals(); meal++) {
                log.info("P{} réfléchit", id);
                sleepBetween(props.thinkMs().min(), props.thinkMs().max());

                int[] forks = assignment.forksFor(meal);
                log.info("P{} a faim (repas {}), fourchettes {}", id, meal, format(forks));
                sendEvent(EventType.HUNGRY, forks);

                strategy.acquire(forks);
                log.info("P{} mange (repas {}), fourchettes {}", id, meal, format(forks));
                sendEvent(EventType.EATING, forks);
                sleepBetween(props.eatMs().min(), props.eatMs().max());

                // DONE est envoyé AVANT de rendre les fourchettes : sinon un voisin pourrait
                // commencer à manger avant que le moniteur sache que j'ai fini (fausse violation).
                sendEvent(EventType.DONE, forks);
                strategy.release(forks);
            }
            log.info("P{} a fini ses {} repas : fin", id, props.meals());
            sendEvent(EventType.FINISHED, List.of());
            strategy.finished();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("P{} interrompu", id);
        }
    }

    private void sendEvent(EventType type, int[] forks) {
        sendEvent(type, Arrays.stream(forks).boxed().toList());
    }

    private void sendEvent(EventType type, List<Integer> forks) {
        // événement local : tick, puis l'horloge du moniteur est fusionnée à la réponse
        long lamport = clock.tick();
        PhilosopherEvent event = new PhilosopherEvent(props.id(), type, lamport,
                System.currentTimeMillis(), forks, UUID.randomUUID().toString(), props.mode().name());
        long monitorClock = monitor.send(event);
        if (monitorClock >= 0) {
            clock.receive(monitorClock);
        }
    }

    private void sleepBetween(long min, long max) throws InterruptedException {
        long duration = min >= max ? min : ThreadLocalRandom.current().nextLong(min, max + 1);
        Thread.sleep(duration);
    }

    private static String format(int[] forks) {
        return "F" + forks[0] + " et F" + forks[1];
    }
}
