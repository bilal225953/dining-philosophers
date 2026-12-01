package com.philosophers.philosopher;

import com.philosophers.common.ProtocolMessage;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingDeque;

/**
 * Mode TOKEN : envoi des messages en HTTP sans jamais bloquer le thread du protocole.
 *
 * Une file et un thread d'envoi par voisin :
 *  - un voisin lent ou arrêté ne retarde que ses propres messages ;
 *  - les messages vers un même voisin partent dans l'ordre.
 * Si l'envoi échoue après les essais (fallback de PeerClient), le message est remis
 * en tête de file et renvoyé plus tard, avant les suivants.
 */
public class HttpOutbox implements TokenNode.Outbox {

    private final PeerClient client;
    private final long retryLaterMs;
    private final Map<Integer, BlockingDeque<ProtocolMessage>> queues = new ConcurrentHashMap<>();
    private final List<Thread> senders = new CopyOnWriteArrayList<>();

    public HttpOutbox(PeerClient client, long retryLaterMs) {
        this.client = client;
        this.retryLaterMs = retryLaterMs;
    }

    @Override
    public void send(int to, ProtocolMessage message) {
        // la file de ce voisin (et son thread) est créée au premier message
        queues.computeIfAbsent(to, this::startSender).add(message);
    }

    private BlockingDeque<ProtocolMessage> startSender(int to) {
        BlockingDeque<ProtocolMessage> queue = new LinkedBlockingDeque<>();
        Thread sender = new Thread(() -> sendLoop(to, queue), "outbox-to-P" + to);
        sender.setDaemon(true);
        sender.start();
        senders.add(sender);
        return queue;
    }

    private void sendLoop(int to, BlockingDeque<ProtocolMessage> queue) {
        try {
            while (true) {
                ProtocolMessage message = queue.takeFirst();
                if (!client.send("peer-" + to, to, message)) {
                    // échec (fallback) : on remet le message en tête de file et on réessaie plus tard
                    queue.putFirst(message);
                    Thread.sleep(retryLaterMs);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public void stop() {
        senders.forEach(Thread::interrupt);
    }
}
