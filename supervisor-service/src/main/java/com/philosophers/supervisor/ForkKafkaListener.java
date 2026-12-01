package com.philosophers.supervisor;

import com.philosophers.common.ForkCommand;
import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkReplyMessage;
import com.philosophers.common.ForkRequest;
import com.philosophers.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Transport KAFKA : le superviseur lit les requêtes sur fork-requests (clé = philosopherId),
 * appelle le même ForkService que l'API REST, et répond sur fork-replies (même clé).
 * Le philosophe retrouve sa réponse grâce au requestId.
 *
 * concurrency = nombre de partitions : cinq threads consomment en parallèle, comme les threads de
 * Tomcat en HTTP. Sans cela le mode unsafe ne verrait jamais de requêtes simultanées. Les requêtes
 * d'un même philosophe vont dans la même partition (même clé) donc restent dans l'ordre.
 */
@Component
@ConditionalOnProperty(name = "supervisor.transport", havingValue = "KAFKA")
public class ForkKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(ForkKafkaListener.class);

    private final ForkService forkService;
    private final KafkaTemplate<String, Object> kafka;

    public ForkKafkaListener(ForkService forkService, KafkaTemplate<String, Object> kafka) {
        this.forkService = forkService;
        this.kafka = kafka;
    }

    @KafkaListener(topics = Topics.FORK_REQUESTS, groupId = "supervisor",
            concurrency = "${supervisor.kafka-concurrency:5}")
    public void onCommand(ForkCommand command) {
        ForkReply reply = apply(command);
        int philosopher = command.request().philosopherId();
        kafka.send(Topics.FORK_REPLIES, String.valueOf(philosopher),
                new ForkReplyMessage(command.requestId(), philosopher, reply));
    }

    /** Même aiguillage que ForkController. */
    ForkReply apply(ForkCommand command) {
        ForkRequest request = command.request();
        int fork = request.forks().isEmpty() ? -1 : request.forks().get(0);
        return switch (command.operation()) {
            case CHECK -> forkService.check(fork, request);
            case TAKE -> forkService.take(fork, request);
            case RELEASE -> forkService.release(fork, request);
            case TAKE_PAIR -> forkService.takePair(request);
            case RELEASE_PAIR -> forkService.releasePair(request);
            case FINISHED -> forkService.finished(request);
        };
    }
}
