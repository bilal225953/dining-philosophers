package com.philosophers.philosopher;

import com.philosophers.common.RequestMessage;
import java.util.List;

/**
 * Mode TOKEN : ce que le TokenNode doit retrouver après un redémarrage.
 *
 *  - pour chaque fourchette dont il a vu passer le jeton : le dernier seq connu, et si le jeton
 *    est chez lui (HELD) ou s'il l'a donné (IN_TRANSIT, avec le destinataire) ;
 *  - les demandes en attente qu'il connaît, la sienne comprise.
 *
 * Le TokenNode écrit AVANT d'envoyer (un jeton passe IN_TRANSIT avant de partir) et AVANT de
 * confirmer la réception d'un message. En vrai : JpaTokenStore (H2 sur fichier) ;
 * dans les tests : MemoryTokenStore.
 */
public interface TokenStore {

    enum Status { HELD, IN_TRANSIT }

    /**
     * @param fork   la fourchette
     * @param seq    dernier seq connu pour cette fourchette
     * @param status HELD : le jeton est ici ; IN_TRANSIT : il a été donné à "to" avec ce seq
     * @param to     destinataire du jeton s'il est IN_TRANSIT, sinon le philosophe lui-même
     */
    record Token(int fork, long seq, Status status, int to) {
    }

    /** Vide au tout premier démarrage. */
    List<Token> tokens();

    List<RequestMessage> requests();

    void saveToken(Token token);

    void saveRequest(RequestMessage request);

    void deleteRequest(String requestId);
}
