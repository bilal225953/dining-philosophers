package com.philosophers.supervisor;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Configuration du superviseur (préfixe "supervisor").
 *
 * @param mode          naive, unsafe ou locked
 * @param count         nombre de philosophes, donc de fourchettes
 * @param unsafeDelayMs mode unsafe : pause entre la vérification et la réservation
 */
@ConfigurationProperties(prefix = "supervisor")
public record SupervisorProperties(
        @DefaultValue("locked") Mode mode,
        @DefaultValue("5") int count,
        @DefaultValue("200") long unsafeDelayMs) {

    public enum Mode { NAIVE, UNSAFE, LOCKED }
}
