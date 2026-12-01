package com.philosophers.monitor;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.philosophers.common.EventType;
import com.philosophers.common.PhilosopherEvent;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class EventKafkaListenerTest {

    @Test
    void eventReadFromKafkaIsHandledLikeAnHttpEvent() {
        MonitorService service = mock(MonitorService.class);
        EventKafkaListener listener = new EventKafkaListener(service);
        PhilosopherEvent event = new PhilosopherEvent(1, EventType.EATING, 8, 100, List.of(1, 2), "r1", "TOKEN");

        listener.onEvent(event);

        verify(service).receive(event);
    }
}
