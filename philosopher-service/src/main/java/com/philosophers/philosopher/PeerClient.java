package com.philosophers.philosopher;

import com.philosophers.common.ProtocolMessage;
import com.philosophers.common.ReleaseMessage;
import com.philosophers.common.RequestMessage;
import com.philosophers.common.TokenMessage;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

/**
 * Mode TOKEN : envoie un message du protocole à un autre philosophe, trouvé via Eureka
 * (metadata philosopherId).
 *
 * Résilience (Resilience4j, application.yml) :
 *  - @Retry "peer" : 3 essais, attente de 200 ms puis 400 ms (backoff exponentiel) ;
 *  - @CircuitBreaker : un circuit PAR VOISIN ("peer-0", "peer-1", ...), nommé par l'expression
 *    "#circuit" (paramètre de la méthode). Un voisin arrêté n'ouvre que son propre circuit ;
 *  - fallback (après le dernier essai) : renvoie false, et HttpOutbox remet le message en file
 *    pour le renvoyer plus tard.
 */
@Component
public class PeerClient {

    private static final Logger log = LoggerFactory.getLogger(PeerClient.class);
    private static final String PHILOSOPHER = "philosopher-service";

    private final DiscoveryClient discoveryClient;
    private final RestTemplate restTemplate;

    public PeerClient(DiscoveryClient discoveryClient, RestTemplate restTemplate) {
        this.discoveryClient = discoveryClient;
        this.restTemplate = restTemplate;
    }

    /**
     * @param circuit nom du circuit breaker de ce voisin, "peer-" + to
     * @return true si le voisin a reçu le message
     */
    @Retry(name = "peer", fallbackMethod = "sendLater")
    @CircuitBreaker(name = "#circuit")
    public boolean send(String circuit, int to, ProtocolMessage message) {
        String path = switch (message) {
            case RequestMessage r -> "/protocol/request";
            case TokenMessage t -> "/protocol/token";
            case ReleaseMessage r -> "/protocol/release";
        };
        restTemplate.postForLocation(urlOf(to) + path, message);
        return true;
    }

    /** Fallback : mêmes paramètres que send, plus l'exception. */
    boolean sendLater(String circuit, int to, ProtocolMessage message, Throwable error) {
        log.warn("P{} injoignable ({}) : {} remis en file", to, error.toString(),
                message.getClass().getSimpleName());
        return false;
    }

    /** Attend que les count philosophes soient dans Eureka (au démarrage de tous les services). */
    public void waitForPeers(int count, int maxSeconds) throws InterruptedException {
        for (int i = 0; i < maxSeconds; i++) {
            if (discoveryClient.getInstances(PHILOSOPHER).size() >= count) {
                return;
            }
            Thread.sleep(1000);
        }
        log.warn("Tous les philosophes ne sont pas dans Eureka après {} s, on démarre quand même", maxSeconds);
    }

    private String urlOf(int philosopherId) {
        for (ServiceInstance instance : discoveryClient.getInstances(PHILOSOPHER)) {
            if (String.valueOf(philosopherId).equals(instance.getMetadata().get("philosopherId"))) {
                return instance.getUri().toString();
            }
        }
        throw new IllegalStateException("P" + philosopherId + " introuvable dans Eureka");
    }
}
