package com.philosophers.monitor;

import com.philosophers.common.SupervisorState;
import java.util.List;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

/** Lit l'état du superviseur (GET /forks) pour l'afficher sur le tableau de bord. */
@Component
public class SupervisorStateClient {

    private final DiscoveryClient discoveryClient;
    private final RestTemplate restTemplate;

    public SupervisorStateClient(DiscoveryClient discoveryClient, RestTemplate restTemplate) {
        this.discoveryClient = discoveryClient;
        this.restTemplate = restTemplate;
    }

    /** null si le superviseur est absent (mode SPOILED) ou injoignable. */
    public SupervisorState fetch() {
        List<ServiceInstance> instances = discoveryClient.getInstances("supervisor-service");
        if (instances.isEmpty()) {
            return null;
        }
        try {
            return restTemplate.getForObject(instances.get(0).getUri() + "/forks", SupervisorState.class);
        } catch (RestClientException e) {
            return null;
        }
    }
}
