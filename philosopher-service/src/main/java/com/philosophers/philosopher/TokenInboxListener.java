package com.philosophers.philosopher;

import com.philosophers.common.ProtocolMessage;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Mode TOKEN, transport KAFKA : lit la boîte aux lettres de ce philosophe (équivalent des
 * POST /protocol/* de ProtocolController) et dépose chaque message dans la file du TokenNode.
 *
 * Le groupe de consommateurs est philosopher-{id} : Kafka retient jusqu'où ce philosophe a lu.
 * S'il s'arrête puis revient, il reprend à l'offset suivant et lit les messages envoyés pendant
 * son absence, dans l'ordre. Le message est ajouté à la file en mémoire avant que l'offset soit
 * validé : un crash entre les deux perdrait ce message (comme l'état du TokenNode, qui est en mémoire).
 */
@Component
@ConditionalOnExpression("'${philosopher.mode:SPOILED}'.toUpperCase() == 'TOKEN' and '${philosopher.transport:HTTP}'.toUpperCase() == 'KAFKA'")
public class TokenInboxListener {

    private final TokenNode node;

    public TokenInboxListener(TokenNode node) {
        this.node = node;
    }

    // le nom du topic est Topics.inbox(id) : "philosopher-{id}-inbox"
    @KafkaListener(topics = "philosopher-${philosopher.id}-inbox", groupId = "philosopher-${philosopher.id}")
    public void onMessage(ProtocolMessage message) {
        node.deliver(message);
    }
}
