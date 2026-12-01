package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkRequest;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;

/**
 * Étape 5 : Resilience4j sur les appels au superviseur, avec la vraie configuration
 * (annotations + application.yml), seuls les délais sont raccourcis.
 * Le RestTemplate est simulé : il échoue comme un superviseur arrêté, puis répond comme
 * un superviseur redémarré.
 */
@SpringBootTest(properties = {
        "eureka.client.enabled=false",
        "philosopher.autostart=false",
        "philosopher.mode=LOCKED",
        "philosopher.unavailable-wait-ms=10",
        "spring.cloud.discovery.client.simple.instances.supervisor-service[0].uri=http://localhost:8080",
        "resilience4j.retry.instances.supervisor.wait-duration=10ms",
        "resilience4j.circuitbreaker.instances.supervisor.wait-duration-in-open-state=300ms"})
@Timeout(20)
class SupervisorResilienceTest {

    @Autowired
    SupervisorClient client;

    @Autowired
    CircuitBreakerRegistry circuitBreakers;

    @MockitoBean
    RestTemplate restTemplate;

    private final ForkRequest request = new ForkRequest(0, List.of(0, 1), 1);

    private void supervisorDown() {
        when(restTemplate.postForObject(anyString(), any(), eq(ForkReply.class)))
                .thenThrow(new ResourceAccessException("Connection refused"));
    }

    private void verifyCalls(int expected) {
        verify(restTemplate, times(expected)).postForObject(anyString(), any(), eq(ForkReply.class));
    }

    @Test
    void retryThenFallbackThenOpenCircuitThenRecoveryAfterRestart() throws InterruptedException {
        CircuitBreaker circuit = circuitBreakers.circuitBreaker("supervisor");
        circuit.reset();

        // 1. superviseur arrêté : 3 essais (retry avec backoff), puis le fallback renvoie null
        supervisorDown();
        assertNull(client.takePair(request));
        verifyCalls(3);
        // 3 échecs sur 3 appels (minimum 3, seuil 50 %) : le circuit s'ouvre
        assertEquals(CircuitBreaker.State.OPEN, circuit.getState());

        // 2. circuit ouvert : plus aucun appel réseau, fallback immédiat
        clearInvocations(restTemplate);
        assertNull(client.takePair(request));
        verify(restTemplate, never()).postForObject(anyString(), any(), eq(ForkReply.class));

        // 3. superviseur redémarré : après 300 ms le circuit passe demi-ouvert et laisse passer 2 appels
        reset(restTemplate);
        when(restTemplate.postForObject(anyString(), any(), eq(ForkReply.class))).thenReturn(new ForkReply(true, 42));
        Thread.sleep(500);
        assertEquals(CircuitBreaker.State.HALF_OPEN, circuit.getState());
        assertTrue(client.takePair(request).success());
        assertTrue(client.takePair(request).success());
        // 2 succès en demi-ouvert : le circuit se referme
        assertEquals(CircuitBreaker.State.CLOSED, circuit.getState());
    }

    @Test
    void retrySucceedsWhenTheSupervisorComesBackBetweenTwoAttempts() {
        circuitBreakers.circuitBreaker("supervisor").reset();
        // premier essai : refusé (superviseur en train de redémarrer), deuxième : réponse
        when(restTemplate.postForObject(anyString(), any(), eq(ForkReply.class)))
                .thenThrow(new ResourceAccessException("Connection refused"))
                .thenReturn(new ForkReply(true, 7));

        ForkReply reply = client.takePair(request);

        assertTrue(reply.success());
        verifyCalls(2);
    }
}
