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
import java.util.concurrent.TimeUnit;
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
 *
 * Persistance (TokenStore, H2 sur fichier en vrai) : jetons, seq et demandes en attente sont
 * écrits AVANT chaque envoi de jeton et avant de confirmer la réception d'un message. Au
 * redémarrage, le nœud recharge cet état au lieu de recréer son jeton initial (sinon il y
 * aurait deux jetons pour Fi), renvoie les jetons qu'il avait donnés et diffuse le release
 * de sa dernière demande (voir le constructeur).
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

    /** Message reçu d'un autre philosophe, dont l'expéditeur attend la fin du traitement. */
    record Received(ProtocolMessage message, CountDownLatch processed) {
    }

    /** Priorité d'une demande : d'abord le ts, puis le numéro du philosophe pour départager. */
    static final Comparator<RequestMessage> PRIORITY =
            Comparator.comparingLong(RequestMessage::ts).thenComparingInt(RequestMessage::from);

    private static final long RECEIVE_TIMEOUT_SECONDS = 10;

    private final int id;
    private final int count;
    private final LamportClock clock;
    private final Outbox outbox;
    private final TokenStore store;

    // la boîte aux lettres : tout ce qui modifie l'état passe par elle
    private final BlockingQueue<Object> inbox = new LinkedBlockingQueue<>();
    private Thread thread;

    // ===== État : lu et modifié UNIQUEMENT par le thread qui vide l'inbox =====
    private State state = State.THINKING;
    private RequestMessage myRequest;          // ma demande en cours, null si je réfléchis
    private String lastRequestId;              // ma dernière demande, encore dans la base (voir onDone)
    private CountDownLatch canEat;             // ouvert quand je passe EATING
    private final TreeSet<RequestMessage> queue = new TreeSet<>(PRIORITY);   // demandes en attente, triées
    private final Set<String> finishedRequests = new HashSet<>();            // requestId déjà servis (release vu)
    private final Map<Integer, Long> tokens = new TreeMap<>();               // jetons détenus : fourchette -> seq
    private final Map<Integer, Long> lastSeq = new HashMap<>();              // dernier seq vu par fourchette

    // copie de l'état pour GET /protocol/state, remplacée après chaque message (volatile : lue par un autre thread)
    private volatile TokenNodeState snapshot;

    /** Sans persistance (tests) : l'état est perdu à l'arrêt. */
    public TokenNode(int id, int count, LamportClock clock, Outbox outbox) {
        this(id, count, clock, outbox, new MemoryTokenStore());
    }

    public TokenNode(int id, int count, LamportClock clock, Outbox outbox, TokenStore store) {
        this.id = id;
        this.count = count;
        this.clock = clock;
        this.outbox = outbox;
        this.store = store;
        List<TokenStore.Token> saved = store.tokens();
        if (saved.isEmpty()) {
            // premier démarrage : Pi détient le jeton de Fi (seq 0)
            tokens.put(id, 0L);
            lastSeq.put(id, 0L);
            store.saveToken(new TokenStore.Token(id, 0, TokenStore.Status.HELD, id));
        } else {
            restore(saved, store.requests());
        }
        publishSnapshot();
    }

    /**
     * Redémarrage : on reprend l'état sauvegardé. Le thread du protocole ne tourne pas encore,
     * on peut donc modifier l'état ici. Les messages en attente dans la file d'envoi ont été
     * perdus avec l'ancien processus : on renvoie ce qui doit l'être (les doublons sont ignorés
     * par le receveur grâce à seq et requestId).
     */
    private void restore(List<TokenStore.Token> saved, List<RequestMessage> requests) {
        for (RequestMessage request : requests) {
            clock.receive(request.ts());   // mes futurs tickets passeront après les demandes déjà connues
        }
        for (TokenStore.Token token : saved) {
            lastSeq.put(token.fork(), token.seq());
            if (token.status() == TokenStore.Status.HELD) {
                tokens.put(token.fork(), token.seq());
            } else {
                // le jeton est peut-être resté dans la file d'envoi : on le renvoie avec le même seq
                outbox.send(token.to(), new TokenMessage(token.fork(), token.seq(), id, token.to(), clock.tick()));
                log.info("P{} renvoie le jeton F{} à P{} (seq={}) : il était en transit à l'arrêt",
                        id, token.fork(), token.to(), token.seq());
            }
        }
        RequestMessage mine = null;   // ma dernière demande (peut-être en cours à l'arrêt)
        for (RequestMessage request : requests.stream().sorted(PRIORITY).toList()) {
            if (request.from() != id) {
                queue.add(request);
            } else {
                if (mine != null) {
                    store.deleteRequest(mine.requestId());   // plus ancienne : couverte par le release de la suivante
                }
                mine = request;
            }
        }
        if (mine != null) {
            // je l'annule chez tout le monde (son ts couvre aussi mes demandes plus anciennes). Elle reste
            // dans la base jusqu'à ma prochaine demande : un nouvel arrêt brutal rediffusera ce release.
            finishedRequests.add(mine.requestId());
            lastRequestId = mine.requestId();
            broadcast(new ReleaseMessage(mine.requestId(), id, mine.ts(), clock.tick()));
        }
        log.info("P{} redémarre avec son état sauvegardé : jetons {}, {} demande(s) en attente",
                id, tokens, queue.size());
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

    /** Un message reçu d'un autre philosophe, traité plus tard par le thread du protocole (tests). */
    public void deliver(ProtocolMessage message) {
        inbox.add(message);
    }

    /**
     * Un message reçu d'un autre philosophe (ProtocolController, TokenInboxListener) : attend qu'il
     * soit traité, donc sauvegardé, avant de rendre la main. L'expéditeur n'a sa confirmation (réponse
     * HTTP, offset Kafka validé) qu'une fois le jeton écrit : un arrêt brutal ne peut plus le perdre.
     *
     * @return false si le traitement n'a pas eu lieu à temps (l'expéditeur renverra le message)
     */
    public boolean receive(ProtocolMessage message) throws InterruptedException {
        CountDownLatch processed = new CountDownLatch(1);
        inbox.add(new Received(message, processed));
        return processed.await(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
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
        Object content = message instanceof Received received ? received.message() : message;
        switch (content) {
            case Hungry hungry -> onHungry(hungry);
            case Done done -> onDone();
            case RequestMessage request -> onRequest(request);
            case TokenMessage token -> onToken(token);
            case ReleaseMessage release -> onRelease(release);
            default -> log.warn("P{} : message inconnu {}", id, content);
        }
        applyRule();
        publishSnapshot();
        if (message instanceof Received received) {
            received.processed().countDown();   // l'état est sauvegardé : on peut confirmer la réception
        }
    }

    // ================= Messages locaux =================

    private void onHungry(Hungry hungry) {
        state = State.HUNGRY;
        myRequest = hungry.request();
        canEat = hungry.canEat();
        queue.add(myRequest);   // ma demande est dans ma file, comme celles des autres
        store.saveRequest(myRequest);   // avant la diffusion : au redémarrage, je saurai l'annuler
        if (lastRequestId != null) {
            store.deleteRequest(lastRequestId);   // ma demande précédente, gardée jusqu'ici (voir onDone)
        }
        lastRequestId = myRequest.requestId();
        log.info("P{} demande {} avec le ticket ts={}", id, forks(myRequest), myRequest.ts());
        broadcast(myRequest);
    }

    private void onDone() {
        state = State.THINKING;
        queue.remove(myRequest);
        finishedRequests.add(myRequest.requestId());
        // release : les autres retirent ma demande de leur file
        broadcast(new ReleaseMessage(myRequest.requestId(), id, myRequest.ts(), clock.tick()));
        log.info("P{} a fini de manger : release diffusé", id);
        // ma demande reste dans la base jusqu'à la suivante : si le release est perdu avec la file
        // d'envoi (arrêt brutal), il sera rediffusé au redémarrage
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
        store.saveRequest(request);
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
        store.saveToken(new TokenStore.Token(token.forkId(), token.seq(), TokenStore.Status.HELD, id));
        log.info("P{} reçoit le jeton F{} de P{} (seq={})", id, token.forkId(), token.from(), token.seq());
    }

    private void onRelease(ReleaseMessage release) {
        clock.receive(release.lamport());
        finishedRequests.add(release.requestId());   // si la demande arrive plus tard, elle sera ignorée
        // Les tickets d'un philosophe sont croissants et il n'a qu'une demande à la fois : ce release clôt
        // aussi ses demandes plus anciennes (ticket <= ts). Utile après un redémarrage, quand le release
        // d'une demande précédente a été perdu avec la file d'envoi.
        List<RequestMessage> closed = queue.stream()
                .filter(r -> r.from() == release.from()
                        && (r.requestId().equals(release.requestId()) || r.ts() <= release.ts()))
                .toList();
        for (RequestMessage r : closed) {
            queue.remove(r);
            store.deleteRequest(r.requestId());
        }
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
        // écrit AVANT l'envoi : redémarré, je saurai que je ne détiens plus ce jeton
        store.saveToken(new TokenStore.Token(fork, seq, TokenStore.Status.IN_TRANSIT, winner.from()));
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
