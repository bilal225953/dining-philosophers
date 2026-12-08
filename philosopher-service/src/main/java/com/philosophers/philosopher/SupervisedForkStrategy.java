package com.philosophers.philosopher;

import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkRequest;
import com.philosophers.common.LamportClock;
import java.util.Arrays;
import java.util.function.Supplier;

/**
 * Base commune des stratégies qui passent par le superviseur (NAIVE, UNSAFE, LOCKED, FAIR).
 * Elle gère l'horloge de Lamport des échanges :
 *  - chaque requête part avec horloge + 1 (envoi = événement local) ;
 *  - chaque réponse est fusionnée : horloge = max(horloge, reçue) + 1.
 * C'est ce qui garantit que "A rend la fourchette" précède "B la prend" dans l'ordre de Lamport.
 */
public abstract class SupervisedForkStrategy implements ForkStrategy {

    protected final PhilosopherProperties props;
    protected final SupervisorClient supervisor;
    private final LamportClock clock;

    protected SupervisedForkStrategy(PhilosopherProperties props, SupervisorClient supervisor, LamportClock clock) {
        this.props = props;
        this.supervisor = supervisor;
        this.clock = clock;
    }

    @Override
    public void finished() throws InterruptedException {
        untilAnswered(() -> supervisor.finished(request()));
    }

    /** Nouvelle requête : l'envoi est un événement local, donc tick. */
    protected ForkRequest request(int... forks) {
        return new ForkRequest(props.id(), Arrays.stream(forks).boxed().toList(), clock.tick());
    }

    /** Fusionne l'horloge du superviseur. null = superviseur injoignable (le fallback a déjà patienté). */
    protected ForkReply merge(ForkReply reply) {
        if (reply != null) {
            clock.receive(reply.lamport());
        }
        return reply;
    }

    /** Répète l'appel jusqu'à obtenir une réponse (utile pour rendre les fourchettes). */
    protected ForkReply untilAnswered(Supplier<ForkReply> call) throws InterruptedException {
        while (true) {
            ForkReply reply = merge(call.get());
            if (reply != null) {
                return reply;
            }
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
        }
    }
}
