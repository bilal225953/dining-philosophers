package com.philosophers.philosopher;

import com.philosophers.common.PhilosopherEvent;
import com.philosophers.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Transport KAFKA : publie les événements sur le topic philosopher-events, clé = philosopherId
 * (les événements d'un même philosophe restent dans l'ordre).
 *
 * Différences avec HTTP :
 *  - le moniteur n'a pas besoin d'être là : Kafka garde les événements jusqu'à sa reprise ;
 *  - pas de réponse, donc pas d'horloge du moniteur à fusionner (send renvoie -1). Les horloges
 *    des philosophes restent cohérentes grâce au superviseur ou aux messages du protocole TOKEN.
 */
@Component
@ConditionalOnProperty(name = "philosopher.transport", havingValue = "KAFKA")
public class KafkaMonitorClient extends MonitorClient {

    private static final Logger log = LoggerFactory.getLogger(KafkaMonitorClient.class);

    private final KafkaTemplate<String, Object> kafka;

    public KafkaMonitorClient(KafkaTemplate<String, Object> kafka) {
        super(null, null);
        this.kafka = kafka;
    }

    @Override
    public long send(PhilosopherEvent event) {
        try {
            kafka.send(Topics.EVENTS, String.valueOf(event.philosopherId()), event)
                    .whenComplete((result, error) -> {
                        if (error != null) {
                            log.warn("Envoi à Kafka impossible ({}) : {}", event.type(), error.toString());
                        }
                    });
        } catch (RuntimeException e) {
            // Kafka injoignable (metadata introuvables dans max.block.ms) : comme en HTTP, on continue
            log.warn("Envoi à Kafka impossible ({}) : {}", event.type(), e.toString());
        }
        return -1;
    }

    /** Rien à attendre : le moniteur peut démarrer plus tard, il lira les événements au démarrage. */
    @Override
    public void waitForMonitor(int maxSeconds) {
    }
}
