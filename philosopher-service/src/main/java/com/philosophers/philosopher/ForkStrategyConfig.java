package com.philosophers.philosopher;

import com.philosophers.common.LamportClock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Choisit la stratégie selon philosopher.mode (pattern Strategy). */
@Configuration
public class ForkStrategyConfig {

    @Bean
    public ForkStrategy forkStrategy(PhilosopherProperties props, SupervisorClient supervisor, LamportClock clock) {
        return switch (props.mode()) {
            case SPOILED -> new SpoiledForkStrategy();
            case NAIVE -> new NaiveForkStrategy(props, supervisor, clock);
            // UNSAFE et LOCKED : même code côté philosophe (take-pair), la différence est dans le superviseur
            case UNSAFE, LOCKED -> new PairForkStrategy(props, supervisor, clock);
            case TOKEN -> throw new IllegalStateException("Le mode TOKEN arrive avec la partie 3.3");
        };
    }
}
