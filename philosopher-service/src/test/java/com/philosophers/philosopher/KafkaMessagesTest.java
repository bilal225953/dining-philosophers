package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import com.philosophers.common.EventType;
import com.philosophers.common.ForkCommand;
import com.philosophers.common.ForkCommand.Operation;
import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkReplyMessage;
import com.philosophers.common.ForkRequest;
import com.philosophers.common.PhilosopherEvent;
import com.philosophers.common.ReleaseMessage;
import com.philosophers.common.RequestMessage;
import com.philosophers.common.TokenMessage;
import java.util.List;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

/**
 * Sérialisation JSON des messages Kafka, avec les mêmes classes que celles configurées dans
 * application.yml (JsonSerializer / JsonDeserializer). Le type du message voyage dans un en-tête
 * Kafka : c'est ce qui permet de relire un ProtocolMessage comme RequestMessage, TokenMessage
 * ou ReleaseMessage.
 */
@Timeout(10)
class KafkaMessagesTest {

    private static Object roundTrip(Object message) {
        try (JsonSerializer<Object> serializer = new JsonSerializer<>();
             JsonDeserializer<Object> deserializer = new JsonDeserializer<>()) {
            deserializer.addTrustedPackages("com.philosophers.common");
            Headers headers = new RecordHeaders();
            byte[] bytes = serializer.serialize("topic", headers, message);
            return deserializer.deserialize("topic", headers, bytes);
        }
    }

    @Test
    void eventKeepsEveryFieldIncludingLamport() {
        PhilosopherEvent event = new PhilosopherEvent(3, EventType.EATING, 42, 1_700_000_000_000L,
                List.of(3, 4), "req-1", "TOKEN");

        PhilosopherEvent back = assertInstanceOf(PhilosopherEvent.class, roundTrip(event));

        assertEquals(event, back);
        assertEquals(42, back.lamport());
    }

    @Test
    void forkCommandKeepsOperationAndRequest() {
        for (Operation operation : Operation.values()) {
            ForkCommand command = new ForkCommand("id-" + operation, operation,
                    new ForkRequest(2, List.of(2, 3), 17));

            assertEquals(command, roundTrip(command));
        }
    }

    @Test
    void forkReplyMessageKeepsCorrelationIdAndSupervisorClock() {
        ForkReplyMessage reply = new ForkReplyMessage("id-9", 4, new ForkReply(true, 99));

        assertEquals(reply, roundTrip(reply));
    }

    @Test
    void protocolMessagesComeBackWithTheirOwnType() {
        RequestMessage request = new RequestMessage("r1", 1, 30, List.of(1, 2));
        TokenMessage token = new TokenMessage(2, 5, 1, 2, 31);
        ReleaseMessage release = new ReleaseMessage("r1", 1, 30, 32);

        assertEquals(request, assertInstanceOf(RequestMessage.class, roundTrip(request)));
        assertEquals(token, assertInstanceOf(TokenMessage.class, roundTrip(token)));
        assertEquals(release, assertInstanceOf(ReleaseMessage.class, roundTrip(release)));
    }
}
