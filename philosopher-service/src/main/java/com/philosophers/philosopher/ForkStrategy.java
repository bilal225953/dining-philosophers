package com.philosophers.philosopher;

/**
 * Pattern Strategy : comment un philosophe obtient et rend ses fourchettes.
 * Une implémentation par mode (SPOILED, NAIVE, UNSAFE, LOCKED, TOKEN).
 */
public interface ForkStrategy {

    /** Bloque jusqu'à ce que le philosophe tienne toutes les fourchettes demandées. */
    void acquire(int[] forks);

    void release(int[] forks);
}
