package com.philosophers.common;

/**
 * Réponse du superviseur.
 *
 * @param success GET : la fourchette est libre ; take : la réservation est accordée ;
 *                release : la libération est acceptée
 * @param lamport horloge du superviseur après le traitement, que le philosophe fusionne (max + 1)
 */
public record ForkReply(boolean success, long lamport) {
}
