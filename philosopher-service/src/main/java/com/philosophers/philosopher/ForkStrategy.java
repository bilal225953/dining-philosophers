package com.philosophers.philosopher;

/**
 * Pattern Strategy : comment un philosophe obtient et rend ses fourchettes.
 * Une implémentation par mode (SPOILED, NAIVE, UNSAFE, LOCKED et FAIR, TOKEN).
 */
public interface ForkStrategy {

    /** Bloque jusqu'à ce que le philosophe tienne toutes les fourchettes demandées. */
    void acquire(int[] forks) throws InterruptedException;

    void release(int[] forks) throws InterruptedException;

    /** Appelé après le dernier repas (le superviseur affiche alors l'ordre de service). */
    default void finished() throws InterruptedException {
        // rien par défaut
    }
}
