package com.philosophers.common;

/**
 * Requête au superviseur sur le topic fork-requests. En HTTP, l'opération est dans l'URL
 * (/forks/{id}/take, /forks/take-pair, ...) ; en Kafka il n'y a pas d'URL, donc on la met dans le message.
 *
 * @param requestId identifiant unique : le superviseur le recopie dans la réponse (corrélation)
 * @param operation ce que le philosophe demande
 * @param request   la requête habituelle (philosophe, fourchettes, horloge de Lamport)
 */
public record ForkCommand(String requestId, Operation operation, ForkRequest request) {

    public enum Operation { CHECK, TAKE, RELEASE, TAKE_PAIR, RELEASE_PAIR, FINISHED }
}
