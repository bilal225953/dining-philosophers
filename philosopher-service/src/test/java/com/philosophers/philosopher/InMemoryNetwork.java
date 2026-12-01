package com.philosophers.philosopher;

import com.philosophers.common.ProtocolMessage;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Réseau en mémoire entre TokenNode, pour les tests : chaque message est livré
 * après un délai aléatoire (0 à maxDelayMicros), donc les messages peuvent se doubler,
 * comme sur un vrai réseau. maxDelayMicros = 0 : livraison immédiate.
 */
class InMemoryNetwork {

    final List<TokenNode> nodes = new ArrayList<>();
    private final long maxDelayMicros;
    private final ScheduledExecutorService delays = Executors.newScheduledThreadPool(2);

    InMemoryNetwork(long maxDelayMicros) {
        this.maxDelayMicros = maxDelayMicros;
    }

    TokenNode.Outbox outbox() {
        return this::send;
    }

    private void send(int to, ProtocolMessage message) {
        long delay = maxDelayMicros == 0 ? 0 : ThreadLocalRandom.current().nextLong(maxDelayMicros + 1);
        delays.schedule(() -> nodes.get(to).deliver(message), delay, TimeUnit.MICROSECONDS);
    }

    void stop() {
        delays.shutdownNow();
        nodes.forEach(TokenNode::stop);
    }
}
