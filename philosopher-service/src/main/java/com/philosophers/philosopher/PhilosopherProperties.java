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
 * @param mode    SPOILED (cette session), les autres modes viendront ensuite
 */
@ConfigurationProperties(prefix = "philosopher")
public record PhilosopherProperties(
        @DefaultValue("0") int id,
        @DefaultValue("5") int count,
        @DefaultValue("10") int meals,
        @DefaultValue Range thinkMs,
        @DefaultValue Range eatMs,
        @DefaultValue("SPOILED") Mode mode) {

    public enum Mode { SPOILED, NAIVE, UNSAFE, LOCKED, TOKEN }

    /** Intervalle de durée en millisecondes. */
    public record Range(@DefaultValue("1000") long min, @DefaultValue("3000") long max) {
    }
}
