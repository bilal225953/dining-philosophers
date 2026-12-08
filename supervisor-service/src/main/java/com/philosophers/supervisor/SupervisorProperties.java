package com.philosophers.supervisor;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Configuration du superviseur (préfixe "supervisor").
 *
 * @param mode          naive, unsafe, locked ou fair
 * @param count         nombre de philosophes, donc de fourchettes
 * @param unsafeDelayMs mode unsafe : pause entre la vérification et la réservation
 * @param fairTimeoutMs mode fair : un philosophe en file qui ne redemande plus depuis ce délai
 *                      (arrêté, injoignable) est retiré de la file, pour ne pas bloquer ses voisins
 */
@ConfigurationProperties(prefix = "supervisor")
public record SupervisorProperties(
        @DefaultValue("locked") Mode mode,
        @DefaultValue("5") int count,
        @DefaultValue("200") long unsafeDelayMs,
        @DefaultValue("3000") long fairTimeoutMs) {

    public enum Mode { NAIVE, UNSAFE, LOCKED, FAIR }
}
