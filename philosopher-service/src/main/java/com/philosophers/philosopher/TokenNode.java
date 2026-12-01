package com.philosophers.philosopher;

import com.philosophers.common.LamportClock;
import com.philosophers.common.ProtocolMessage;
import com.philosophers.common.ReleaseMessage;
import com.philosophers.common.RequestMessage;
import com.philosophers.common.TokenMessage;
import com.philosophers.common.TokenNodeState;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Mode TOKEN (partie 3.3) : un philosophe du protocole à jetons, sans superviseur.
 *
 * Principe :
 *  - chaque fourchette a un jeton unique ; au départ, Pi détient le jeton de Fi ;
 *  - pour manger, Pi diffuse à tous les autres une demande portant un ticket de Lamport (ts) ;
 *  - chacun range les demandes qu'il connaît dans une file triée par (ts, philosopherId) :
 *    la plus petite est la plus prioritaire ;
 *  - RÈGLE UNIQUE, appliquée après chaque message : un jeton qui ne sert pas à un repas
 *    en cours va à la demande la plus prioritaire qui en a besoin (y compris la mienne) ;
 *  - Pi mange quand il détient les jetons de toutes ses fourchettes ;
 *  - en fin de repas, Pi diffuse un release : chacun retire la demande de sa file.
 *
 * Concurrence : les contrôleurs HTTP et le thread du philosophe ne modifient jamais l'état.
 * Ils déposent des messages dans la BlockingQueue "inbox", et un seul thread (startThread)
 * les traite un par un. L'état n'a donc besoin d'aucun verrou.
 */
public class TokenNode {

    private static final Logger log = LoggerFactory.getLogger(TokenNode.class);

    public enum State { THINKING, HUNGRY, EATING }

    /** Envoi d'un message à un autre philosophe : HTTP en vrai (HttpOutbox), en mémoire dans les tests. */
    public interface Outbox {
        void send(int to, ProtocolMessage message);
    }

    /** Message local : mon philosophe a faim. canEat est ouvert quand il peut manger. */
    record Hungry(RequestMessage request, CountDownLatch canEat) {
    }

    /** Message local : mon philosophe a fini de manger. */
    record Done() {
    }

    /** Priorité d'une demande : d'abord le ts, puis le numéro du philosophe pour départager. */
    static final Comparator<RequestMessage> PRIORITY =
            Comparator.comparingLong(RequestMessage::ts).thenComparingInt(RequestMessage::from);

    private final int id;
    private final int count;
    private final LamportClock clock;
    private final Outbox outbox;

    // la boîte aux lettres : tout ce qui modifie l'état passe par elle
    private final BlockingQueue<Object> inbox = new LinkedBlockingQueue<>();
    private Thread thread;

    // ===== État : lu et modifié UNIQUEMENT par le thread qui vide l'inbox =====
    private State state = State.THINKING;
    private RequestMessage myRequest;          // ma demande en cours, null si je réfléchis
    private CountDownLatch canEat;             // ouvert quand je passe EATING
    private final TreeSet<RequestMessage> queue = new TreeSet<>(PRIORITY);   // demandes en attente, triées
    private final Set<String> finishedRequests = new HashSet<>();            // requestId déjà servis (release vu)
    private final Map<Integer, Long> tokens = new TreeMap<>();               // jetons détenus : fourchette -> seq
    private final Map<Integer, Long> lastSeq = new HashMap<>();              // dernier seq vu par fourchette

    // copie de l'état pour GET /protocol/state, remplacée après chaque message (volatile : lue par un autre thread)
    private volatile TokenNodeState snapshot;

    public TokenNode(int id, int count, LamportClock clock, Outbox outbox) {
        this.id = id;
        this.count = count;
        this.clock = clock;
        this.outbox = outbox;
        // au départ, Pi détient le jeton de Fi (seq 0)
        tokens.put(id, 0L);
        lastSeq.put(id, 0L);
        publishSnapshot();
    }

    // ================= Entrées (appelées depuis d'autres threads) =================

    /**
     * Le philosophe a faim. La demande reçoit son ticket de Lamport maintenant, et le garde
     * jusqu'au repas. Renvoie un loquet qui s'ouvre quand le philosophe peut manger.
     */
    public CountDownLatch requestForks(int[] forks) {
        RequestMessage request = new RequestMessage(UUID.randomUUID().toString(), id, clock.tick(),
                Arrays.stream(forks).boxed().toList());
        CountDownLatch latch = new CountDownLatch(1);
        inbox.add(new Hungry(request, latch));
        return latch;
    }

    /** Le philosophe a fini de manger. */
    public void releaseForks() {
        inbox.add(new Done());
    }

    /** Un message reçu d'un autre philosophe (appelé par ProtocolController). */
    public void deliver(ProtocolMessage message) {
        inbox.add(message);
    }

    /** Dernier état publié, pour le tableau de bord. */
    public TokenNodeState snapshot() {
        return snapshot;
    }

    // ================= Le thread unique qui applique les modifications =================

    public void start() {
        thread = new Thread(() -> {
            try {
                while (true) {
                    Object message = inbox.take();   // attend le prochain message
                    try {
                        handle(message);
                    } catch (RuntimeException e) {
                        // un message mal formé ne doit pas tuer le thread d'état
                        log.error("P{} : erreur en traitant {}", id, message, e);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "token-node-" + id);
        thread.setDaemon(true);
        thread.start();
    }

    public void stop() {
        if (thread != null) {
            thread.interrupt();
        }
    }

    /** Tests : traite dans le thread appelant tous les messages en attente (au lieu de start). */
    void processPending() {
        Object message;
        while ((message = inbox.poll()) != null) {
            handle(message);
        }
    }

    /** Traite un message, puis réapplique la règle unique. */
    void handle(Object message) {
        switch (message) {
            case Hungry hungry -> onHungry(hungry);
            case Done done -> onDone();
            case RequestMessage request -> onRequest(request);
            case TokenMessage token -> onToken(token);
            case ReleaseMessage release -> onRelease(release);
            default -> log.warn("P{} : message inconnu {}", id, message);
        }
        applyRule();
        publishSnapshot();
    }

    // ================= Messages locaux =================

    private void onHungry(Hungry hungry) {
        state = State.HUNGRY;
        myRequest = hungry.request();
        canEat = hungry.canEat();
        queue.add(myRequest);   // ma demande est dans ma file, comme celles des autres
        log.info("P{} demande {} avec le ticket ts={}", id, forks(myRequest), myRequest.ts());
        broadcast(myRequest);
    }

    private void onDone() {
        state = State.THINKING;
        queue.remove(myRequest);
        finishedRequests.add(myRequest.requestId());
        // release : les autres retirent ma demande de leur file
        broadcast(new ReleaseMessage(myRequest.requestId(), id, clock.tick()));
        log.info("P{} a fini de manger : release diffusé", id);
        myRequest = null;
        // applyRule (appelé ensuite par handle) donne mes jetons aux demandes en attente
    }

    // ================= Messages reçus des autres philosophes =================

    private void onRequest(RequestMessage request) {
        clock.receive(request.ts());   // fusion de Lamport : mes futurs tickets seront plus grands
        // idempotence : déjà dans la file, ou déjà servie (release arrivé avant la demande)
        if (finishedRequests.contains(request.requestId()) || isQueued(request.requestId())) {
            log.debug("P{} : demande {} déjà connue, ignorée", id, request.requestId());
            return;
        }
        queue.add(request);
        log.info("P{} reçoit la demande de P{} pour {} (ts={})", id, request.from(), forks(request), request.ts());
    }

    private void onToken(TokenMessage token) {
        clock.receive(token.lamport());
        // un jeton déjà vu (même seq ou plus ancien) est un doublon : on l'ignore
        if (token.seq() <= lastSeq.getOrDefault(token.forkId(), 0L)) {
            log.info("P{} : jeton F{} seq={} déjà vu, ignoré", id, token.forkId(), token.seq());
            return;
        }
        lastSeq.put(token.forkId(), token.seq());
        tokens.put(token.forkId(), token.seq());
        log.info("P{} reçoit le jeton F{} de P{} (seq={})", id, token.forkId(), token.from(), token.seq());
    }

    private void onRelease(ReleaseMessage release) {
        clock.receive(release.lamport());
        finishedRequests.add(release.requestId());   // si la demande arrive plus tard, elle sera ignorée
        queue.removeIf(r -> r.requestId().equals(release.requestId()));
    }

    // ================= La règle unique =================

    /**
     * Un jeton qui ne sert pas à un repas en cours va à la demande la plus prioritaire qui en a besoin.
     * Conséquences :
     *  - un philosophe qui mange ne cède jamais ses jetons ;
     *  - un philosophe affamé cède à une demande plus ancienne que la sienne (ce qui évite l'interblocage) ;
     *  - un jeton dont personne ne veut reste où il est.
     */
    private void applyRule() {
        for (int fork : List.copyOf(tokens.keySet())) {
            if (state == State.EATING && myRequest.forks().contains(fork)) {
                continue;   // jeton utilisé par mon repas en cours : je ne cède jamais
            }
            RequestMessage winner = mostPriorityRequestFor(fork);
            if (winner == null || winner.from() == id) {
                continue;   // personne n'en veut, ou c'est moi le plus prioritaire : je garde
            }
            giveToken(fork, winner);
        }
        // ai-je maintenant les jetons de toutes mes fourchettes ?
        if (state == State.HUNGRY && tokens.keySet().containsAll(myRequest.forks())) {
            state = State.EATING;
            log.info("P{} détient les jetons de {} : il mange", id, forks(myRequest));
            canEat.countDown();   // réveille le thread du philosophe bloqué dans acquire()
        }
    }

    /** La première demande de la file (donc la plus prioritaire) qui veut cette fourchette. */
    private RequestMessage mostPriorityRequestFor(int fork) {
        for (RequestMessage request : queue) {   // TreeSet : parcours dans l'ordre (ts, philosopherId)
            if (request.forks().contains(fork)) {
                return request;
            }
        }
        return null;
    }

    private void giveToken(int fork, RequestMessage winner) {
        long seq = tokens.remove(fork) + 1;   // +1 à chaque transfert
        lastSeq.put(fork, seq);
        outbox.send(winner.from(), new TokenMessage(fork, seq, id, winner.from(), clock.tick()));
        if (state == State.HUNGRY && myRequest.forks().contains(fork)) {
            // j'en avais besoin aussi : c'est une vraie cession au profit d'une demande plus ancienne
            log.info("P{} cède le jeton F{} à P{} : (ts={}, P{}) passe avant ma demande (ts={}, P{})",
                    id, fork, winner.from(), winner.ts(), winner.from(), myRequest.ts(), id);
        } else {
            log.info("P{} donne le jeton F{} à P{} (ts={}, seq={})", id, fork, winner.from(), winner.ts(), seq);
        }
    }

    // ================= Outils =================

    private void broadcast(ProtocolMessage message) {
        for (int other = 0; other < count; other++) {
            if (other != id) {
                outbox.send(other, message);
            }
        }
    }

    private boolean isQueued(String requestId) {
        return queue.stream().anyMatch(r -> r.requestId().equals(requestId));
    }

    private void publishSnapshot() {
        snapshot = new TokenNodeState(id, count, state.name(), new TreeMap<>(tokens), myRequest,
                List.copyOf(queue), clock.get());
    }

    private static String forks(RequestMessage request) {
        return "F" + request.forks().get(0) + " et F" + request.forks().get(1);
    }
}
