package com.philosophers.philosopher;

import com.philosophers.common.LamportClock;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Mode TOKEN seulement : le nœud du protocole et son envoi HTTP. */
@Configuration
@ConditionalOnProperty(name = "philosopher.mode", havingValue = "TOKEN")
public class TokenConfig {

    @Bean(destroyMethod = "stop")
    public HttpOutbox httpOutbox(PeerClient client, PhilosopherProperties props) {
        return new HttpOutbox(client, props.unavailableWaitMs());
    }

    @Bean(initMethod = "start", destroyMethod = "stop")
    public TokenNode tokenNode(PhilosopherProperties props, LamportClock clock, HttpOutbox outbox) {
        return new TokenNode(props.id(), props.count(), clock, outbox);
    }
}
