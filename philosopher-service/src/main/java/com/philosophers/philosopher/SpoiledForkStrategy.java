package com.philosophers.philosopher;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Mode SPOILED (partie 1) : philosophes gâtés. Aucune ressource n'est partagée,
 * chacun "prend" ses fourchettes sans rien demander à personne.
 * Les voisins peuvent donc manger en même temps.
 */
@Component
@ConditionalOnProperty(name = "philosopher.mode", havingValue = "SPOILED", matchIfMissing = true)
public class SpoiledForkStrategy implements ForkStrategy {

    @Override
    public void acquire(int[] forks) {
        // rien à faire
    }

    @Override
    public void release(int[] forks) {
        // rien à faire
    }
}
