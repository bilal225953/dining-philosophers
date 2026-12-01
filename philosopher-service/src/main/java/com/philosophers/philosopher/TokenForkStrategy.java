package com.philosophers.philosopher;

/**
 * Mode TOKEN (partie 3.3) : pas de superviseur, les philosophes s'échangent des jetons.
 * Toute la logique est dans TokenNode ; la stratégie ne fait que déposer les demandes et attendre.
 */
public class TokenForkStrategy implements ForkStrategy {

    private final TokenNode node;

    public TokenForkStrategy(TokenNode node) {
        this.node = node;
    }

    @Override
    public void acquire(int[] forks) throws InterruptedException {
        // bloque jusqu'à ce que le thread du protocole ait réuni tous les jetons
        node.requestForks(forks).await();
    }

    @Override
    public void release(int[] forks) {
        node.releaseForks();
    }
}
