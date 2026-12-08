package com.philosophers.common;

/**
 * Fin de repas (POST /protocol/release), diffusée à tous les autres philosophes :
 * la demande requestId est servie, chacun la retire de sa file.
 *
 * @param requestId la demande terminée
 * @param from      philosophe qui a fini de manger
 * @param ts        ticket de la demande terminée. Les tickets d'un philosophe sont croissants et il n'a
 *                  qu'une demande à la fois : ses demandes de ticket <= ts sont donc toutes terminées
 *                  (utile si le release d'une demande précédente a été perdu, voir TokenNode.onRelease)
 * @param lamport   horloge de l'expéditeur à l'envoi, fusionnée par le receveur (max + 1)
 */
public record ReleaseMessage(String requestId, int from, long ts, long lamport) implements ProtocolMessage {
}
