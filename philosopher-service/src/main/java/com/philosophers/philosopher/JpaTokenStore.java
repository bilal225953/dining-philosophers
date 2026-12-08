package com.philosophers.philosopher;

import com.philosophers.common.RequestMessage;
import java.util.List;

/**
 * Mode TOKEN : l'état du TokenNode dans H2 sur fichier (Spring Data JPA), un fichier par philosophe.
 * Chaque save est une transaction validée avant de rendre la main, et l'URL de la base porte
 * WRITE_DELAY=0 : un kill -9 juste après ne perd pas l'écriture (voir application.yml).
 */
public class JpaTokenStore implements TokenStore {

    private final TokenRepository tokens;
    private final PendingRequestRepository requests;

    public JpaTokenStore(TokenRepository tokens, PendingRequestRepository requests) {
        this.tokens = tokens;
        this.requests = requests;
    }

    @Override
    public List<Token> tokens() {
        return tokens.findAll().stream().map(TokenEntity::toToken).toList();
    }

    @Override
    public List<RequestMessage> requests() {
        return requests.findAll().stream().map(PendingRequestEntity::toRequest).toList();
    }

    @Override
    public void saveToken(Token token) {
        tokens.save(new TokenEntity(token));
    }

    @Override
    public void saveRequest(RequestMessage request) {
        requests.save(new PendingRequestEntity(request));
    }

    @Override
    public void deleteRequest(String requestId) {
        requests.deleteById(requestId);
    }
}
