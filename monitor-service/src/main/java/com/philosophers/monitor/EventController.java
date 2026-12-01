package com.philosophers.monitor;

import com.philosophers.common.PhilosopherEvent;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class EventController {

    private final MonitorService monitorService;

    public EventController(MonitorService monitorService) {
        this.monitorService = monitorService;
    }

    /** Transport HTTP : un philosophe envoie un événement, on renvoie l'horloge du moniteur. */
    @PostMapping("/events")
    public long receive(@RequestBody PhilosopherEvent event) {
        return monitorService.receive(event);
    }
}
