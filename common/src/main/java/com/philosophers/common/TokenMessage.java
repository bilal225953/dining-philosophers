package com.philosophers.common;

/**
 * Transfert du jeton d'une fourchette (POST /protocol/token).
 *
 * @param forkId  la fourchette dont c'est le jeton
 * @param seq     numéro de transfert, +1 à chaque passage : le receveur ignore seq <= dernier vu (doublon)
 * @param from    philosophe qui cède le jeton
 * @param to      philosophe qui le reçoit
 * @param lamport horloge de l'expéditeur à l'envoi, fusionnée par le receveur (max + 1)
 */
public record TokenMessage(int forkId, long seq, int from, int to, long lamport) implements ProtocolMessage {
}
