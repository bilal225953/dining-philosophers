package com.philosophers.philosopher;

import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkRequest;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

/**
 * Appels REST au superviseur (transport HTTP, le défaut). L'adresse vient d'Eureka.
 * Transport KAFKA : KafkaSupervisorClient.
 *
 * Résilience (Resilience4j, configuration "supervisor" dans application.yml) :
 *  - @Retry : jusqu'à 3 essais avec une attente qui double (backoff exponentiel) ;
 *  - @CircuitBreaker : si trop d'appels échouent, le circuit s'ouvre et les appels suivants
 *    échouent tout de suite, sans attendre le timeout ;
 *  - fallback (sur @Retry, donc après le dernier essai) : le philosophe patiente puis la
 *    stratégie réessaie. Le fallback renvoie null, qui veut dire "pas de réponse".
 */
@Component
@ConditionalOnProperty(name = "philosopher.transport", havingValue = "HTTP", matchIfMissing = true)
public class SupervisorClient {

    private static final Logger log = LoggerFactory.getLogger(SupervisorClient.class);
    private static final String SUPERVISOR = "supervisor-service";

    private final DiscoveryClient discoveryClient;
    private final RestTemplate restTemplate;
    private final PhilosopherProperties props;

    public SupervisorClient(DiscoveryClient discoveryClient, RestTemplate restTemplate, PhilosopherProperties props) {
        this.discoveryClient = discoveryClient;
        this.restTemplate = restTemplate;
        this.props = props;
    }

    @Retry(name = "supervisor", fallbackMethod = "waitAndRetryLater")
    @CircuitBreaker(name = "supervisor")
    public ForkReply check(int fork, ForkRequest request) {
        return restTemplate.getForObject(url("/forks/{id}?philosopherId={p}&lamport={l}"),
                ForkReply.class, fork, request.philosopherId(), request.lamport());
    }

    @Retry(name = "supervisor", fallbackMethod = "waitAndRetryLater")
    @CircuitBreaker(name = "supervisor")
    public ForkReply take(int fork, ForkRequest request) {
        return restTemplate.postForObject(url("/forks/{id}/take"), request, ForkReply.class, fork);
    }

    @Retry(name = "supervisor", fallbackMethod = "waitAndRetryLater")
    @CircuitBreaker(name = "supervisor")
    public ForkReply release(int fork, ForkRequest request) {
        return restTemplate.postForObject(url("/forks/{id}/release"), request, ForkReply.class, fork);
    }

    @Retry(name = "supervisor", fallbackMethod = "waitAndRetryLater")
    @CircuitBreaker(name = "supervisor")
    public ForkReply takePair(ForkRequest request) {
        return restTemplate.postForObject(url("/forks/take-pair"), request, ForkReply.class);
    }

    @Retry(name = "supervisor", fallbackMethod = "waitAndRetryLater")
    @CircuitBreaker(name = "supervisor")
    public ForkReply releasePair(ForkRequest request) {
        return restTemplate.postForObject(url("/forks/release-pair"), request, ForkReply.class);
    }

    @Retry(name = "supervisor", fallbackMethod = "waitAndRetryLater")
    @CircuitBreaker(name = "supervisor")
    public ForkReply finished(ForkRequest request) {
        return restTemplate.postForObject(url("/finished"), request, ForkReply.class);
    }

    // Fallbacks : mêmes paramètres que la méthode protégée, plus l'exception.

    ForkReply waitAndRetryLater(int fork, ForkRequest request, Throwable error) {
        return waitAndRetryLater(request, error);
    }

    ForkReply waitAndRetryLater(ForkRequest request, Throwable error) {
        log.warn("P{} : superviseur indisponible ({}), nouvel essai dans {} ms",
                request.philosopherId(), error.toString(), props.unavailableWaitMs());
        try {
            Thread.sleep(props.unavailableWaitMs());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return null;
    }

    /** Attend que le superviseur apparaisse dans Eureka (au démarrage de tous les services). */
    public void waitForSupervisor(int maxSeconds) throws InterruptedException {
        for (int i = 0; i < maxSeconds; i++) {
            if (!discoveryClient.getInstances(SUPERVISOR).isEmpty()) {
                return;
            }
            Thread.sleep(1000);
        }
        log.warn("Le superviseur n'est pas apparu dans Eureka après {} s, on démarre quand même", maxSeconds);
    }

    private String url(String path) {
        List<ServiceInstance> instances = discoveryClient.getInstances(SUPERVISOR);
        if (instances.isEmpty()) {
            throw new IllegalStateException("superviseur introuvable dans Eureka");
        }
        return instances.get(0).getUri() + path;
    }
}
