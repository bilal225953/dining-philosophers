package com.philosophers.philosopher;

import com.philosophers.common.ProtocolMessage;
import com.philosophers.common.Topics;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Mode TOKEN, transport KAFKA : le message est publié dans la boîte aux lettres du destinataire
 * (topic philosopher-{to}-inbox, clé = expéditeur).
 *
 * Contrairement à HttpOutbox, il n'y a pas de file par voisin ni de retry applicatif : si le voisin
 * est arrêté, Kafka conserve le message dans le topic jusqu'à sa reprise. L'envoi se fait dans un
 * thread à part pour que le thread du protocole ne bloque jamais (le premier envoi attend les
 * métadonnées du topic). Si Kafka lui-même refuse le message, on le republie plus tard :
 * les doublons sont ignorés grâce à requestId et seq.
 */
public class KafkaOutbox implements TokenNode.Outbox {

    private static final Logger log = LoggerFactory.getLogger(KafkaOutbox.class);

    private final int id;
    private final KafkaTemplate<String, Object> kafka;
    private final long retryLaterMs;
    // un seul thread : les messages partent dans l'ordre où le protocole les a produits
    private final ScheduledExecutorService sender;

    public KafkaOutbox(int id, KafkaTemplate<String, Object> kafka, long retryLaterMs) {
        this.id = id;
        this.kafka = kafka;
        this.retryLaterMs = retryLaterMs;
        this.sender = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "kafka-outbox-P" + id);
            thread.setDaemon(true);
            return thread;
        });
    }

    @Override
    public void send(int to, ProtocolMessage message) {
        sender.execute(() -> publish(to, message));
    }

    private void publish(int to, ProtocolMessage message) {
        try {
            kafka.send(Topics.inbox(to), String.valueOf(id), message).whenComplete((result, error) -> {
                if (error != null) {
                    retryLater(to, message, error);
                }
            });
        } catch (RuntimeException e) {
            retryLater(to, message, e);
        }
    }

    private void retryLater(int to, ProtocolMessage message, Throwable error) {
        log.warn("P{} : Kafka a refusé {} pour P{} ({}), nouvel essai dans {} ms",
                id, message.getClass().getSimpleName(), to, error.toString(), retryLaterMs);
        sender.schedule(() -> publish(to, message), retryLaterMs, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        sender.shutdownNow();
    }
}
