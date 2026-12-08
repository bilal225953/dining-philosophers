package com.philosophers.philosopher;

import com.philosophers.common.LamportClock;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Choisit la stratégie selon philosopher.mode (pattern Strategy). */
@Configuration
public class ForkStrategyConfig {

    @Bean
    public ForkStrategy forkStrategy(PhilosopherProperties props, SupervisorClient supervisor, LamportClock clock,
                                     ObjectProvider<TokenNode> tokenNode) {
        return switch (props.mode()) {
            case SPOILED -> new SpoiledForkStrategy();
            case NAIVE -> new NaiveForkStrategy(props, supervisor, clock);
            // UNSAFE, LOCKED et FAIR : même code côté philosophe (take-pair), la différence est dans le superviseur
            case UNSAFE, LOCKED, FAIR -> new PairForkStrategy(props, supervisor, clock);
            // TOKEN : pas de superviseur, le TokenNode n'existe que dans ce mode (TokenConfig)
            case TOKEN -> new TokenForkStrategy(tokenNode.getObject());
        };
    }
}
