package com.philosophers.common;

/**
 * Fin de repas (POST /protocol/release), diffusée à tous les autres philosophes :
 * la demande requestId est servie, chacun la retire de sa file.
 *
 * @param requestId la demande terminée
 * @param from      philosophe qui a fini de manger
 * @param lamport   horloge de l'expéditeur à l'envoi, fusionnée par le receveur (max + 1)
 */
public record ReleaseMessage(String requestId, int from, long lamport) implements ProtocolMessage {
}
