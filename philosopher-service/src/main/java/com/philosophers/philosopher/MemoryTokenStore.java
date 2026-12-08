package com.philosophers.philosopher;

import com.philosophers.common.RequestMessage;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * TokenStore en mémoire (tests). Un même objet passé à un nouveau TokenNode simule
 * un redémarrage avec une base qui a survécu ; un objet neuf, un redémarrage sans persistance.
 */
public class MemoryTokenStore implements TokenStore {

    private final Map<Integer, Token> tokens = new ConcurrentHashMap<>();
    private final Map<String, RequestMessage> requests = new ConcurrentHashMap<>();

    @Override
    public List<Token> tokens() {
        return new ArrayList<>(tokens.values());
    }

    @Override
    public List<RequestMessage> requests() {
        return new ArrayList<>(requests.values());
    }

    @Override
    public void saveToken(Token token) {
        tokens.put(token.fork(), token);
    }

    @Override
    public void saveRequest(RequestMessage request) {
        requests.put(request.requestId(), request);
    }

    @Override
    public void deleteRequest(String requestId) {
        requests.remove(requestId);
    }
}
