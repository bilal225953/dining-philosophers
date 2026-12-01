package com.philosophers.common;

import java.util.List;

/**
 * Événement envoyé par un philosophe au moniteur (POST /events).
 *
 * @param philosopherId identifiant du philosophe (0 à N-1)
 * @param type          HUNGRY, EATING, DONE ou FINISHED
 * @param lamport       valeur de l'horloge de Lamport du philosophe pour cet événement
 * @param timestamp     heure réelle en millisecondes (System.currentTimeMillis)
 * @param forks         les deux fourchettes concernées par le repas
 * @param requestId     identifiant unique de l'événement (permet d'ignorer un doublon)
 * @param mode          mode du philosophe (SPOILED, NAIVE, ...), affiché par le tableau de bord
 */
public record PhilosopherEvent(
        int philosopherId,
        EventType type,
        long lamport,
        long timestamp,
        List<Integer> forks,
        String requestId,
        String mode) {
}
