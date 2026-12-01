package com.philosophers.monitor;

import com.philosophers.common.TokenNodeState;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

/** Mode TOKEN : lit l'état de chaque philosophe (GET /protocol/state) pour le tableau de bord. */
@Component
public class TokenStateClient {

    private final DiscoveryClient discoveryClient;
    private final RestTemplate restTemplate;

    public TokenStateClient(DiscoveryClient discoveryClient, RestTemplate restTemplate) {
        this.discoveryClient = discoveryClient;
        this.restTemplate = restTemplate;
    }

    /** Les philosophes qui ont répondu, triés par numéro. Un philosophe injoignable est simplement absent. */
    public List<TokenNodeState> fetchAll() {
        List<TokenNodeState> states = new ArrayList<>();
        for (ServiceInstance instance : discoveryClient.getInstances("philosopher-service")) {
            try {
                TokenNodeState state = restTemplate.getForObject(
                        instance.getUri() + "/protocol/state", TokenNodeState.class);
                if (state != null) {
                    states.add(state);
                }
            } catch (RestClientException e) {
                // injoignable (ou pas en mode TOKEN) : ses jetons apparaîtront "en transit"
            }
        }
        states.sort(Comparator.comparingInt(TokenNodeState::philosopherId));
        return states;
    }
}
