package com.philosophers.philosopher;

import com.philosophers.common.LamportClock;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;

/** Mode TOKEN seulement : le nœud du protocole et son envoi (HTTP ou Kafka, selon philosopher.transport). */
@Configuration
@ConditionalOnProperty(name = "philosopher.mode", havingValue = "TOKEN")
public class TokenConfig {

    /** Transport HTTP (défaut) : une file et un thread d'envoi par voisin. */
    @Bean(destroyMethod = "stop")
    @ConditionalOnProperty(name = "philosopher.transport", havingValue = "HTTP", matchIfMissing = true)
    public HttpOutbox httpOutbox(PeerClient client, PhilosopherProperties props) {
        return new HttpOutbox(client, props.unavailableWaitMs());
    }

    /** Transport KAFKA : un topic par philosophe (philosopher-{id}-inbox). */
    @Bean(destroyMethod = "stop")
    @ConditionalOnProperty(name = "philosopher.transport", havingValue = "KAFKA")
    public KafkaOutbox kafkaOutbox(KafkaTemplate<String, Object> kafka, PhilosopherProperties props) {
        return new KafkaOutbox(props.id(), kafka, props.unavailableWaitMs());
    }

    @Bean(initMethod = "start", destroyMethod = "stop")
    public TokenNode tokenNode(PhilosopherProperties props, LamportClock clock, TokenNode.Outbox outbox) {
        return new TokenNode(props.id(), props.count(), clock, outbox);
    }
}
