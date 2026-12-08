package com.philosophers.philosopher;

import com.philosophers.common.ForkReply;
import com.philosophers.common.LamportClock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Modes UNSAFE (partie 3.1), LOCKED (partie 3.2) et FAIR : le philosophe demande ses deux fourchettes
 * d'un coup (take-pair) et réessaie tant que c'est refusé.
 * Le code est le même dans les trois modes : c'est le superviseur qui est sûr (locked), sûr et
 * équitable (fair) ou non (unsafe). En fair, chaque nouvel essai garde la place du philosophe dans
 * la file du superviseur ; ne plus réessayer pendant supervisor.fair-timeout-ms la lui fait perdre.
 */
public class PairForkStrategy extends SupervisedForkStrategy {

    private static final Logger log = LoggerFactory.getLogger(PairForkStrategy.class);

    public PairForkStrategy(PhilosopherProperties props, SupervisorClient supervisor, LamportClock clock) {
        super(props, supervisor, clock);
    }

    @Override
    public void acquire(int[] forks) throws InterruptedException {
        while (true) {
            ForkReply reply = merge(supervisor.takePair(request(forks)));
            if (reply != null && reply.success()) {
                return;
            }
            Thread.sleep(props.pollMs());
        }
    }

    @Override
    public void release(int[] forks) throws InterruptedException {
        ForkReply reply = untilAnswered(() -> supervisor.releasePair(request(forks)));
        if (!reply.success()) {
            // possible si le superviseur a redémarré pendant le repas : il a oublié l'attribution
            log.warn("P{} : le superviseur a refusé de reprendre F{} et F{}", props.id(), forks[0], forks[1]);
        }
    }
}
