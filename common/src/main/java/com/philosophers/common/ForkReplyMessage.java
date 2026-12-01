package com.philosophers.common;

/**
 * Réponse du superviseur sur le topic fork-replies (clé Kafka = philosopherId).
 * Tous les philosophes lisent ce topic ; chacun ne retient que le requestId qu'il attend.
 *
 * @param requestId     le requestId de la ForkCommand à laquelle on répond
 * @param philosopherId le philosophe destinataire
 * @param reply         la réponse habituelle (succès + horloge de Lamport du superviseur)
 */
public record ForkReplyMessage(String requestId, int philosopherId, ForkReply reply) {
}
