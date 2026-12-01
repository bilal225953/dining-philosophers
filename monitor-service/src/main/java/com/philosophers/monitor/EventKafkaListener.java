package com.philosophers.monitor;

import com.philosophers.common.PhilosopherEvent;
import com.philosophers.common.Topics;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Transport KAFKA : le moniteur consomme le topic philosopher-events (clé = philosopherId).
 *
 * Le groupe de consommateurs (monitor.kafka-group) décide qui lit quoi :
 *  - même groupe pour deux moniteurs : les partitions sont réparties entre eux, chaque événement
 *    est lu une seule fois ;
 *  - groupes différents : chaque moniteur reçoit tous les événements.
 * Kafka garde l'offset de lecture de chaque groupe : un moniteur arrêté reprend là où il s'était
 * arrêté, les événements envoyés pendant son absence ne sont pas perdus.
 */
@Component
@ConditionalOnProperty(name = "monitor.transport", havingValue = "KAFKA")
public class EventKafkaListener {

    private final MonitorService monitorService;

    public EventKafkaListener(MonitorService monitorService) {
        this.monitorService = monitorService;
    }

    /** Un événement reçu en Kafka est traité comme un POST /events (sans réponse d'horloge). */
    @KafkaListener(topics = Topics.EVENTS, groupId = "${monitor.kafka-group:monitor}")
    public void onEvent(PhilosopherEvent event) {
        monitorService.receive(event);
    }
}
