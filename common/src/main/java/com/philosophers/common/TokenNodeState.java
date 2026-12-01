package com.philosophers.common;

import java.util.List;
import java.util.Map;

/**
 * État d'un philosophe en mode TOKEN (GET /protocol/state), lu par le tableau de bord du moniteur.
 *
 * @param philosopherId  le philosophe
 * @param count          nombre de philosophes (et de fourchettes)
 * @param state          THINKING, HUNGRY ou EATING
 * @param tokens         jetons détenus : numéro de fourchette -> seq
 * @param currentRequest sa demande en cours (null s'il réfléchit)
 * @param queue          les demandes en attente qu'il connaît, de la plus prioritaire à la moins prioritaire
 * @param lamport        son horloge de Lamport
 */
public record TokenNodeState(
        int philosopherId,
        int count,
        String state,
        Map<Integer, Long> tokens,
        RequestMessage currentRequest,
        List<RequestMessage> queue,
        long lamport) {
}
