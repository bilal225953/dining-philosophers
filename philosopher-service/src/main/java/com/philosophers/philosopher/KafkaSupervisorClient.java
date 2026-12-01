package com.philosophers.philosopher;

import com.philosophers.common.ForkCommand;
import com.philosophers.common.ForkCommand.Operation;
import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkReplyMessage;
import com.philosophers.common.ForkRequest;
import com.philosophers.common.Topics;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Transport KAFKA : requête/réponse avec le superviseur à travers deux topics.
 *
 *  - la requête part sur fork-requests (clé = philosopherId) avec un requestId unique ;
 *  - le superviseur répond sur fork-replies, en recopiant le requestId ;
 *  - tous les philosophes lisent fork-replies (un groupe par philosophe) et chacun ne retient que
 *    les réponses dont il attend le requestId : c'est la corrélation.
 *
 * Pas de retry ni de circuit breaker : si le superviseur est arrêté, la requête reste dans le
 * topic et le philosophe attend la réponse. On ne renvoie jamais une requête, sinon le superviseur
 * l'exécuterait deux fois (par exemple deux take-pair du même philosophe, le second serait refusé
 * pour toujours car le superviseur croirait que les fourchettes sont déjà à lui).
 */
@Component
@ConditionalOnProperty(name = "philosopher.transport", havingValue = "KAFKA")
public class KafkaSupervisorClient extends SupervisorClient {

    private static final Logger log = LoggerFactory.getLogger(KafkaSupervisorClient.class);
    private static final long LOG_EVERY_SECONDS = 10;

    private final KafkaTemplate<String, Object> kafka;
    private final Map<String, CompletableFuture<ForkReply>> pending = new ConcurrentHashMap<>();

    public KafkaSupervisorClient(KafkaTemplate<String, Object> kafka, PhilosopherProperties props) {
        super(null, null, props);
        this.kafka = kafka;
    }

    @Override
    public ForkReply check(int fork, ForkRequest request) {
        return call(Operation.CHECK, request);
    }

    @Override
    public ForkReply take(int fork, ForkRequest request) {
        return call(Operation.TAKE, request);
    }

    @Override
    public ForkReply release(int fork, ForkRequest request) {
        return call(Operation.RELEASE, request);
    }

    @Override
    public ForkReply takePair(ForkRequest request) {
        return call(Operation.TAKE_PAIR, request);
    }

    @Override
    public ForkReply releasePair(ForkRequest request) {
        return call(Operation.RELEASE_PAIR, request);
    }

    @Override
    public ForkReply finished(ForkRequest request) {
        return call(Operation.FINISHED, request);
    }

    /** Réponses du superviseur : chaque philosophe a son propre groupe, donc les reçoit toutes. */
    @KafkaListener(topics = Topics.FORK_REPLIES, groupId = "philosopher-${philosopher.id}-replies")
    public void onReply(ForkReplyMessage message) {
        CompletableFuture<ForkReply> waiting = pending.remove(message.requestId());
        if (waiting != null) {
            waiting.complete(message.reply());
        }
        // sinon : réponse destinée à un autre philosophe, ignorée
    }

    /** Envoie la requête et attend la réponse. Renvoie null seulement si le thread est interrompu. */
    private ForkReply call(Operation operation, ForkRequest request) {
        String requestId = UUID.randomUUID().toString();
        CompletableFuture<ForkReply> future = new CompletableFuture<>();
        pending.put(requestId, future);
        try {
            kafka.send(Topics.FORK_REQUESTS, String.valueOf(request.philosopherId()),
                    new ForkCommand(requestId, operation, request));
            while (true) {
                try {
                    return future.get(LOG_EVERY_SECONDS, TimeUnit.SECONDS);
                } catch (TimeoutException e) {
                    log.warn("P{} : pas de réponse du superviseur à {} depuis un moment, on attend (requête conservée dans Kafka)",
                            request.philosopherId(), operation);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (ExecutionException e) {
            throw new IllegalStateException(e);
        } finally {
            pending.remove(requestId);
        }
    }

    /** Rien à attendre : la requête patiente dans le topic jusqu'au démarrage du superviseur. */
    @Override
    public void waitForSupervisor(int maxSeconds) {
    }
}
