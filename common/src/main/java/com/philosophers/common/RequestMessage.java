package com.philosophers.common;

import java.util.List;

/**
 * Demande de fourchettes (POST /protocol/request), diffusée à tous les autres philosophes.
 *
 * @param requestId identifiant unique de la demande (un doublon est ignoré)
 * @param from      philosophe qui demande
 * @param ts        ticket de Lamport de la demande : il ne change jamais jusqu'au repas.
 *                  Priorité = (ts, from), le plus petit passe en premier.
 *                  Le receveur fusionne aussi ts dans son horloge (max + 1).
 * @param forks     les fourchettes voulues
 */
public record RequestMessage(String requestId, int from, long ts, List<Integer> forks) implements ProtocolMessage {
}
