package com.philosophers.supervisor;

import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkRequest;
import com.philosophers.common.LamportClock;
import com.philosophers.common.SupervisorState;
import com.philosophers.supervisor.SupervisorProperties.Mode;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongPredicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Le superviseur : il sait qui tient chaque fourchette.
 *
 * Trois modes :
 *  - naive  : aucun contrôle, "take" donne la fourchette même si elle est prise,
 *             "release" accepte n'importe qui ;
 *  - unsafe : take-pair vérifie puis réserve, mais sans verrou (avec une pause entre les deux) ;
 *  - locked : un ReentrantLock rend "vérifier les deux puis réserver les deux" atomique,
 *             et release vérifie le propriétaire.
 *
 * Horloge de Lamport : chaque requête fait max(horloge, reçue) + 1, et la réponse transporte
 * l'horloge lue APRÈS l'opération. Ainsi une réservation qui a vu une fourchette libérée
 * répond avec une horloge supérieure à celle de la libération.
 */
@Service
public class ForkService {

    private static final Logger log = LoggerFactory.getLogger(ForkService.class);
    private static final int FREE = -1;

    private final Mode mode;
    private final int count;
    private final long unsafeDelayMs;
    private final LamportClock clock;

    // owners.get(f) = philosophe qui tient Ff, FREE si elle est libre.
    // Chaque case est lue et écrite de façon atomique, mais "vérifier puis réserver" ne l'est pas :
    // c'est précisément la faille des modes naive et unsafe.
    private final AtomicIntegerArray owners;
    private final ReentrantLock lock = new ReentrantLock();
    private final List<Integer> servedOrder = new CopyOnWriteArrayList<>();
    private final Set<Integer> finished = ConcurrentHashMap.newKeySet();

    public ForkService(SupervisorProperties props, LamportClock clock) {
        this.mode = props.mode();
        this.count = props.count();
        this.unsafeDelayMs = props.unsafeDelayMs();
        this.clock = clock;
        this.owners = new AtomicIntegerArray(count);
        for (int f = 0; f < count; f++) {
            owners.set(f, FREE);
        }
        log.info("Superviseur en mode {} avec {} fourchettes", mode, count);
    }

    /** GET /forks/{id} : success = la fourchette est libre. */
    public ForkReply check(int fork, ForkRequest request) {
        return handle(request, now -> owners.get(fork) == FREE);
    }

    /** POST /forks/{id}/take. */
    public ForkReply take(int fork, ForkRequest request) {
        int p = request.philosopherId();
        return handle(request, now -> {
            int owner = owners.get(fork);
            if (mode != Mode.NAIVE && owner != FREE) {
                return false;
            }
            if (owner != FREE && owner != p) {
                log.warn("Double attribution : F{} appartient à P{} et est donnée à P{} (aucun contrôle en mode naive)",
                        fork, owner, p);
            }
            owners.set(fork, p);
            log.info("P{} prend F{} (lamport {})", p, fork, now);
            if (forksHeldBy(p) == 2) {
                servedOrder.add(p);
            }
            return true;
        });
    }

    /** POST /forks/{id}/release. */
    public ForkReply release(int fork, ForkRequest request) {
        int p = request.philosopherId();
        return handle(request, now -> {
            if (mode == Mode.LOCKED && owners.get(fork) != p) {
                log.warn("Refusé : P{} veut rendre F{} qui appartient à {}", p, fork, name(owners.get(fork)));
                return false;
            }
            freeFork(fork, p);
            log.info("P{} rend F{} (lamport {})", p, fork, now);
            return true;
        });
    }

    /** POST /forks/take-pair : les deux fourchettes ou rien. */
    public ForkReply takePair(ForkRequest request) {
        int p = request.philosopherId();
        List<Integer> forks = request.forks();
        return handle(request, now -> {
            if (mode != Mode.NAIVE) {
                for (int f : forks) {
                    if (owners.get(f) != FREE) {
                        return false;
                    }
                }
                if (mode == Mode.UNSAFE) {
                    // entre la vérification et la réservation, un autre philosophe peut passer
                    pause(unsafeDelayMs);
                }
            }
            for (int f : forks) {
                int previous = owners.getAndSet(f, p);
                if (previous != FREE && previous != p) {
                    log.warn("Double attribution : F{} appartient à P{} et est donnée à P{} (mode {})",
                            f, previous, p, mode);
                }
            }
            servedOrder.add(p);
            log.info("P{} prend {} (lamport {})", p, format(forks), now);
            return true;
        });
    }

    /** POST /forks/release-pair. En mode locked, refusé si le philosophe ne tient pas les deux. */
    public ForkReply releasePair(ForkRequest request) {
        int p = request.philosopherId();
        List<Integer> forks = request.forks();
        return handle(request, now -> {
            if (mode == Mode.LOCKED) {
                for (int f : forks) {
                    if (owners.get(f) != p) {
                        log.warn("Refusé : P{} veut rendre F{} qui appartient à {}", p, f, name(owners.get(f)));
                        return false;
                    }
                }
            }
            for (int f : forks) {
                freeFork(f, p);
            }
            log.info("P{} rend {} (lamport {})", p, format(forks), now);
            return true;
        });
    }

    /** POST /finished : quand tous ont fini, on affiche l'ordre de service. */
    public ForkReply finished(ForkRequest request) {
        return handle(request, now -> {
            finished.add(request.philosopherId());
            log.info("P{} a fini ses repas ({}/{})", request.philosopherId(), finished.size(), count);
            if (finished.size() == count) {
                log.info("Tous les philosophes ont fini. Ordre de service ({} repas) : {}",
                        servedOrder.size(), servedOrder);
                for (int i = 0; i < count; i++) {
                    int id = i;
                    log.info("  P{} : {} repas", id, servedOrder.stream().filter(x -> x == id).count());
                }
            }
            return true;
        });
    }

    public SupervisorState state() {
        List<Integer> list = new ArrayList<>();
        for (int f = 0; f < count; f++) {
            int owner = owners.get(f);
            list.add(owner == FREE ? null : owner);
        }
        return new SupervisorState(mode.name().toLowerCase(), list, List.copyOf(servedOrder));
    }

    /** Propriétaire actuel (-1 si libre), pour les tests. */
    public int ownerOf(int fork) {
        return owners.get(fork);
    }

    public long clock() {
        return clock.get();
    }

    /**
     * Traite une requête : réception Lamport (max + 1), opération, puis réponse avec l'horloge
     * lue après l'opération. En mode locked, le tout se fait sous le verrou.
     */
    private ForkReply handle(ForkRequest request, LongPredicate operation) {
        boolean useLock = mode == Mode.LOCKED;
        if (useLock) {
            lock.lock();
        }
        try {
            long now = clock.receive(request.lamport());
            boolean success = operation.test(now);
            return new ForkReply(success, clock.get());
        } finally {
            if (useLock) {
                lock.unlock();
            }
        }
    }

    private void freeFork(int fork, int p) {
        int owner = owners.getAndSet(fork, FREE);
        if (owner != p) {
            log.warn("P{} rend F{} qui appartient à {} : accepté sans contrôle (mode {})",
                    p, fork, name(owner), mode);
        }
    }

    private int forksHeldBy(int p) {
        int held = 0;
        for (int f = 0; f < count; f++) {
            if (owners.get(f) == p) {
                held++;
            }
        }
        return held;
    }

    private static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String name(int owner) {
        return owner == FREE ? "personne" : "P" + owner;
    }

    private static String format(List<Integer> forks) {
        return String.join(" et ", forks.stream().map(f -> "F" + f).toList());
    }
}
