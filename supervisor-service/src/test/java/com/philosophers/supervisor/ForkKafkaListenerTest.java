package com.philosophers.supervisor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.philosophers.common.ForkCommand;
import com.philosophers.common.ForkCommand.Operation;
import com.philosophers.common.ForkReplyMessage;
import com.philosophers.common.ForkRequest;
import com.philosophers.common.LamportClock;
import com.philosophers.common.Topics;
import com.philosophers.supervisor.SupervisorProperties.Mode;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;

/** Le listener du superviseur avec le vrai ForkService et un KafkaTemplate simulé (Mockito). */
@Timeout(10)
class ForkKafkaListenerTest {

    private KafkaTemplate<String, Object> kafka;
    private ForkService service;
    private ForkKafkaListener listener;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        kafka = mock(KafkaTemplate.class);
        service = new ForkService(new SupervisorProperties(Mode.LOCKED, 5, 200, 3000), new LamportClock());
        listener = new ForkKafkaListener(service, kafka);
    }

    private ForkReplyMessage lastReply(String key) {
        ArgumentCaptor<Object> reply = ArgumentCaptor.forClass(Object.class);
        verify(kafka).send(eq(Topics.FORK_REPLIES), eq(key), reply.capture());
        return (ForkReplyMessage) reply.getValue();
    }

    @Test
    void replyKeepsRequestIdAndIsKeyedByPhilosopherId() {
        listener.onCommand(new ForkCommand("abc", Operation.TAKE_PAIR, new ForkRequest(2, List.of(2, 3), 10)));

        ForkReplyMessage reply = lastReply("2");
        assertEquals("abc", reply.requestId());
        assertEquals(2, reply.philosopherId());
        assertTrue(reply.reply().success());
        assertEquals(11, reply.reply().lamport(), "même règle qu'en HTTP : max(0, 10) + 1");
        assertEquals(2, service.ownerOf(2));
        assertEquals(2, service.ownerOf(3));
    }

    @Test
    void sameRulesAsRest() {
        listener.apply(new ForkCommand("1", Operation.TAKE_PAIR, new ForkRequest(0, List.of(0, 1), 1)));

        assertFalse(listener.apply(new ForkCommand("2", Operation.TAKE_PAIR, new ForkRequest(1, List.of(1, 2), 1))).success(),
                "F1 est déjà prise");
        assertFalse(listener.apply(new ForkCommand("3", Operation.RELEASE_PAIR, new ForkRequest(1, List.of(0, 1), 1))).success(),
                "locked : on ne rend pas la fourchette d'un autre");
        assertTrue(listener.apply(new ForkCommand("4", Operation.RELEASE_PAIR, new ForkRequest(0, List.of(0, 1), 1))).success());
        assertTrue(listener.apply(new ForkCommand("5", Operation.CHECK, new ForkRequest(0, List.of(0), 1))).success());
        assertTrue(listener.apply(new ForkCommand("6", Operation.TAKE, new ForkRequest(0, List.of(0), 1))).success());
        assertTrue(listener.apply(new ForkCommand("7", Operation.RELEASE, new ForkRequest(0, List.of(0), 1))).success());
        assertTrue(listener.apply(new ForkCommand("8", Operation.FINISHED, new ForkRequest(0, List.of(), 1))).success());
        verify(kafka, org.mockito.Mockito.never()).send(anyString(), anyString(), any());
    }
}
