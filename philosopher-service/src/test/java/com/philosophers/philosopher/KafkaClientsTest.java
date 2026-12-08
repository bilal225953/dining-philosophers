package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.philosophers.common.EventType;
import com.philosophers.common.ForkCommand;
import com.philosophers.common.ForkCommand.Operation;
import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkReplyMessage;
import com.philosophers.common.ForkRequest;
import com.philosophers.common.PhilosopherEvent;
import com.philosophers.common.RequestMessage;
import com.philosophers.common.TokenMessage;
import com.philosophers.common.Topics;
import com.philosophers.philosopher.PhilosopherProperties.Mode;
import com.philosophers.philosopher.PhilosopherProperties.Range;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/** Les clients Kafka du philosophe, avec un KafkaTemplate simulé (Mockito) : aucun broker. */
@Timeout(20)
class KafkaClientsTest {

    private KafkaTemplate<String, Object> kafka;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.<SendResult<String, Object>>completedFuture(null));
    }

    private static PhilosopherProperties props(int id) {
        return new PhilosopherProperties(id, 5, 10, new Range(0, 0), new Range(0, 0), Mode.LOCKED, 1, 0, 1);
    }

    // ---------- événements vers le moniteur ----------

    @Test
    void monitorEventGoesToEventsTopicKeyedByPhilosopherId() {
        KafkaMonitorClient client = new KafkaMonitorClient(kafka);
        PhilosopherEvent event = new PhilosopherEvent(3, EventType.HUNGRY, 7, 1000, List.of(3, 4), "r1", "TOKEN");

        long clock = client.send(event);

        verify(kafka).send(Topics.EVENTS, "3", event);
        assertEquals(-1, clock, "pas de réponse en Kafka : pas d'horloge du moniteur à fusionner");
    }

    @Test
    void monitorEventDoesNotStopThePhilosopherWhenKafkaIsDown() {
        when(kafka.send(anyString(), anyString(), any())).thenThrow(new IllegalStateException("broker absent"));
        KafkaMonitorClient client = new KafkaMonitorClient(kafka);

        long clock = client.send(new PhilosopherEvent(0, EventType.DONE, 1, 1, List.of(0, 1), "r", "LOCKED"));

        assertEquals(-1, clock);
    }

    @Test
    void failedSendIsOnlyLogged() {
        when(kafka.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("timeout")));
        KafkaMonitorClient client = new KafkaMonitorClient(kafka);

        assertEquals(-1, client.send(new PhilosopherEvent(0, EventType.DONE, 1, 1, List.of(0, 1), "r", "LOCKED")));
    }

    // ---------- requêtes au superviseur ----------

    @Test
    void supervisorRequestWaitsForTheReplyWithTheSameRequestId() throws Exception {
        KafkaSupervisorClient client = new KafkaSupervisorClient(kafka, props(2));
        ExecutorService philosopher = Executors.newSingleThreadExecutor();
        try {
            Future<ForkReply> call = philosopher.submit(() -> client.takePair(new ForkRequest(2, List.of(2, 3), 5)));

            ArgumentCaptor<Object> sent = ArgumentCaptor.forClass(Object.class);
            verify(kafka, timeout(2000)).send(eq(Topics.FORK_REQUESTS), eq("2"), sent.capture());
            ForkCommand command = (ForkCommand) sent.getValue();
            assertEquals(Operation.TAKE_PAIR, command.operation());
            assertEquals(List.of(2, 3), command.request().forks());
            assertEquals(5, command.request().lamport(), "l'horloge de Lamport voyage dans le message");

            // la réponse destinée à un autre requestId est ignorée : le philosophe attend toujours
            client.onReply(new ForkReplyMessage("autre-id", 2, new ForkReply(false, 1)));
            Thread.sleep(200);
            assertFalse(call.isDone());

            client.onReply(new ForkReplyMessage(command.requestId(), 2, new ForkReply(true, 12)));
            assertEquals(new ForkReply(true, 12), call.get(2, TimeUnit.SECONDS));
        } finally {
            philosopher.shutdownNow();
        }
    }

    @Test
    void everySupervisorOperationHasItsOwnCommand() throws Exception {
        KafkaSupervisorClient client = new KafkaSupervisorClient(kafka, props(1));
        ExecutorService philosopher = Executors.newSingleThreadExecutor();
        try {
            ForkRequest request = new ForkRequest(1, List.of(1), 1);
            List<Operation> expected = List.of(Operation.CHECK, Operation.TAKE, Operation.RELEASE,
                    Operation.TAKE_PAIR, Operation.RELEASE_PAIR, Operation.FINISHED);
            List<java.util.concurrent.Callable<ForkReply>> calls = List.of(
                    () -> client.check(1, request), () -> client.take(1, request), () -> client.release(1, request),
                    () -> client.takePair(request), () -> client.releasePair(request), () -> client.finished(request));
            ArgumentCaptor<Object> sent = ArgumentCaptor.forClass(Object.class);
            for (int i = 0; i < calls.size(); i++) {
                Future<ForkReply> call = philosopher.submit(calls.get(i));
                verify(kafka, timeout(2000).times(i + 1)).send(eq(Topics.FORK_REQUESTS), eq("1"), sent.capture());
                ForkCommand command = (ForkCommand) sent.getValue();
                assertEquals(expected.get(i), command.operation());
                client.onReply(new ForkReplyMessage(command.requestId(), 1, new ForkReply(true, i)));
                assertTrue(call.get(2, TimeUnit.SECONDS).success());
            }
        } finally {
            philosopher.shutdownNow();
        }
    }

    @Test
    void interruptedPhilosopherStopsWaiting() throws Exception {
        KafkaSupervisorClient client = new KafkaSupervisorClient(kafka, props(0));
        Thread caller = new Thread(() -> client.takePair(new ForkRequest(0, List.of(0, 1), 1)));
        caller.start();
        verify(kafka, timeout(2000)).send(eq(Topics.FORK_REQUESTS), anyString(), any());

        caller.interrupt();
        caller.join(2000);

        assertFalse(caller.isAlive());
    }

    // ---------- messages du protocole TOKEN ----------

    @Test
    void protocolMessageGoesToTheInboxOfItsRecipient() {
        KafkaOutbox outbox = new KafkaOutbox(1, kafka, 50);
        try {
            RequestMessage request = new RequestMessage("r", 1, 9, List.of(1, 2));
            TokenMessage token = new TokenMessage(1, 3, 1, 4, 10);

            outbox.send(3, request);
            outbox.send(4, token);

            verify(kafka, timeout(2000)).send("philosopher-3-inbox", "1", request);
            verify(kafka, timeout(2000)).send("philosopher-4-inbox", "1", token);
        } finally {
            outbox.stop();
        }
    }

    @Test
    void messageRefusedByKafkaIsPublishedAgain() {
        when(kafka.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker en panne")))
                .thenReturn(CompletableFuture.<SendResult<String, Object>>completedFuture(null));
        KafkaOutbox outbox = new KafkaOutbox(0, kafka, 50);
        try {
            outbox.send(1, new TokenMessage(0, 1, 0, 1, 5));

            verify(kafka, timeout(3000).times(2)).send(eq("philosopher-1-inbox"), eq("0"), any());
        } finally {
            outbox.stop();
        }
    }

    @Test
    void inboxListenerHandsMessagesToTheTokenNode() throws InterruptedException {
        TokenNode node = mock(TokenNode.class);
        when(node.receive(any())).thenReturn(true);
        TokenInboxListener listener = new TokenInboxListener(node);
        TokenMessage token = new TokenMessage(2, 4, 1, 2, 8);

        listener.onMessage(token);

        // receive attend le traitement : l'offset n'est validé qu'une fois le message sauvegardé
        verify(node).receive(token);
        verify(node, never()).requestForks(any());
        assertNotNull(Topics.inbox(2));
        assertEquals("philosopher-2-inbox", Topics.inbox(2));
    }
}
