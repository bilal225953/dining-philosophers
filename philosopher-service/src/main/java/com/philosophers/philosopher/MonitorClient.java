package com.philosophers.philosopher;

import com.philosophers.common.PhilosopherEvent;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

/** Envoie les événements au moniteur (transport HTTP, le défaut). L'adresse vient d'Eureka. Transport KAFKA : KafkaMonitorClient. */
@Component
@ConditionalOnProperty(name = "philosopher.transport", havingValue = "HTTP", matchIfMissing = true)
public class MonitorClient {

    private static final Logger log = LoggerFactory.getLogger(MonitorClient.class);
    private static final String MONITOR = "monitor-service";

    private final DiscoveryClient discoveryClient;
    private final RestTemplate restTemplate;

    public MonitorClient(DiscoveryClient discoveryClient, RestTemplate restTemplate) {
        this.discoveryClient = discoveryClient;
        this.restTemplate = restTemplate;
    }

    /**
     * POST /events. Renvoie l'horloge du moniteur, ou -1 si le moniteur est injoignable
     * (le philosophe continue alors à vivre, seul le tableau de bord perd un événement).
     */
    public long send(PhilosopherEvent event) {
        List<ServiceInstance> instances = discoveryClient.getInstances(MONITOR);
        if (instances.isEmpty()) {
            log.warn("Moniteur introuvable dans Eureka, événement perdu : {}", event.type());
            return -1;
        }
        String url = instances.get(0).getUri() + "/events";
        try {
            Long monitorClock = restTemplate.postForObject(url, event, Long.class);
            return monitorClock == null ? -1 : monitorClock;
        } catch (RestClientException e) {
            log.warn("Envoi au moniteur impossible ({}) : {}", event.type(), e.getMessage());
            return -1;
        }
    }

    /** Attend que le moniteur apparaisse dans Eureka (au démarrage de tous les services). */
    public void waitForMonitor(int maxSeconds) throws InterruptedException {
        for (int i = 0; i < maxSeconds; i++) {
            if (!discoveryClient.getInstances(MONITOR).isEmpty()) {
                return;
            }
            Thread.sleep(1000);
        }
        log.warn("Le moniteur n'est pas apparu dans Eureka après {} s, on démarre quand même", maxSeconds);
    }
}
