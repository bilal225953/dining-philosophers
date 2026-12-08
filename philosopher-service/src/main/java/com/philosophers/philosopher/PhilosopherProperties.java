package com.philosophers.philosopher;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Configuration d'un philosophe (préfixe "philosopher" dans application.yml).
 *
 * @param id      identifiant de ce philosophe (0 à count-1)
 * @param count   nombre total de philosophes N
 * @param meals   nombre de repas avant "fin" (0 = infini)
 * @param thinkMs durée de réflexion aléatoire entre min et max
 * @param eatMs   durée de repas aléatoire entre min et max
 * @param mode    SPOILED, NAIVE, UNSAFE, LOCKED, FAIR (superviseur équitable), TOKEN (partie 3.3)
 * @param pollMs  pause entre deux demandes refusées au superviseur
 * @param naivePauseMs      mode NAIVE : pause entre la première et la seconde fourchette
 *                          (0 par défaut ; une valeur élevée rend l'interblocage visible)
 * @param unavailableWaitMs superviseur injoignable : temps d'attente du fallback avant de réessayer ;
 *                          TOKEN : attente avant de renvoyer un message à un voisin injoignable
 */
@ConfigurationProperties(prefix = "philosopher")
public record PhilosopherProperties(
        @DefaultValue("0") int id,
        @DefaultValue("5") int count,
        @DefaultValue("10") int meals,
        @DefaultValue Range thinkMs,
        @DefaultValue Range eatMs,
        @DefaultValue("SPOILED") Mode mode,
        @DefaultValue("100") long pollMs,
        @DefaultValue("0") long naivePauseMs,
        @DefaultValue("2000") long unavailableWaitMs) {

    public enum Mode { SPOILED, NAIVE, UNSAFE, LOCKED, FAIR, TOKEN }

    /** Intervalle de durée en millisecondes. */
    public record Range(@DefaultValue("1000") long min, @DefaultValue("3000") long max) {
    }
}
