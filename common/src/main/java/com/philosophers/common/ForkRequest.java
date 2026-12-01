package com.philosophers.common;

import java.util.List;

/**
 * Requête d'un philosophe au superviseur (prendre, rendre, vérifier des fourchettes).
 *
 * @param philosopherId identifiant du philosophe qui demande
 * @param forks         la ou les fourchettes concernées
 * @param lamport       horloge de Lamport du philosophe au moment de l'envoi
 */
public record ForkRequest(int philosopherId, List<Integer> forks, long lamport) {
}
