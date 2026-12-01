package com.philosophers.philosopher;

import com.philosophers.common.ForkReply;
import com.philosophers.common.LamportClock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Mode NAIVE (partie 2) : une fourchette à la fois, toujours Fi puis F(i+1).
 * Pour chacune : "est-elle libre ?" (GET), puis "je la prends" (POST take).
 *
 * Failles (le superviseur naive ne contrôle rien) :
 *  - deux philosophes peuvent voir la même fourchette libre puis la prendre tous les deux ;
 *  - si chacun tient sa première fourchette, tous attendent la seconde pour toujours (interblocage).
 */
public class NaiveForkStrategy extends SupervisedForkStrategy {

    private static final Logger log = LoggerFactory.getLogger(NaiveForkStrategy.class);

    public NaiveForkStrategy(PhilosopherProperties props, SupervisorClient supervisor, LamportClock clock) {
        super(props, supervisor, clock);
    }

    @Override
    public void acquire(int[] forks) throws InterruptedException {
        takeOne(forks[0]);
        log.info("P{} tient F{}, attend F{}", props.id(), forks[0], forks[1]);
        if (props.naivePauseMs() > 0) {
            Thread.sleep(props.naivePauseMs());
        }
        takeOne(forks[1]);
    }

    private void takeOne(int fork) throws InterruptedException {
        while (true) {
            ForkReply free = merge(supervisor.check(fork, request(fork)));
            if (free != null && free.success()) {
                // entre la vérification ci-dessus et la prise ci-dessous, un voisin peut passer
                ForkReply taken = merge(supervisor.take(fork, request(fork)));
                if (taken != null && taken.success()) {
                    return;
                }
            }
            Thread.sleep(props.pollMs());
        }
    }

    @Override
    public void release(int[] forks) throws InterruptedException {
        for (int fork : forks) {
            untilAnswered(() -> supervisor.release(fork, request(fork)));
        }
    }
}
