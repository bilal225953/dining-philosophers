package com.philosophers.philosopher;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * Injection de pannes (profil Spring "chaos" seulement), sur les messages du protocole TOKEN
 * que ce philosophe reçoit en HTTP (POST /protocol/request, /token, /release). Réglée à chaud par
 * ChaosController (POST /admin/latency, POST /admin/drop-rate).
 *
 *  - latence : chaque message reçu attend latencyMs avant d'être traité ;
 *  - perte : avec la probabilité dropRate, l'échange échoue. Une fois sur deux le message est perdu
 *    avant d'être traité ; une fois sur deux il est traité, mais la réponse est perdue.
 *    L'expéditeur reçoit une erreur (503) dans les deux cas et réessaie (@Retry, puis remise en file) :
 *    il ne peut pas savoir lequel des deux s'est produit. Une réponse perdue crée donc un doublon,
 *    que le receveur doit ignorer (requestId, seq).
 *
 * Les événements vers le moniteur et les appels au superviseur ne sont pas touchés : un événement
 * perdu fausserait le vérificateur, et le superviseur n'est pas idempotent (voir la doc).
 */
@Component
@Profile("chaos")
public class Chaos implements Filter {

    private static final Logger log = LoggerFactory.getLogger(Chaos.class);

    /** Réglages et compteurs, renvoyés par les routes /admin. */
    public record State(long latencyMs, double dropRate, long received, long lostRequests, long lostReplies) {
    }

    private volatile long latencyMs;
    private volatile double dropRate;
    private final AtomicLong received = new AtomicLong();
    private final AtomicLong lostRequests = new AtomicLong();
    private final AtomicLong lostReplies = new AtomicLong();

    public void setLatencyMs(long latencyMs) {
        this.latencyMs = latencyMs;
        log.warn("Chaos : latence de {} ms sur chaque message reçu", latencyMs);
    }

    public void setDropRate(double dropRate) {
        this.dropRate = dropRate;
        log.warn("Chaos : {} % des messages reçus perdus (la moitié avant traitement, la moitié après)",
                Math.round(dropRate * 100));
    }

    public State state() {
        return new State(latencyMs, dropRate, received.get(), lostRequests.get(), lostReplies.get());
    }

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        HttpServletRequest http = (HttpServletRequest) request;
        if (!"POST".equals(http.getMethod()) || !http.getRequestURI().startsWith("/protocol/")) {
            chain.doFilter(request, response);
            return;
        }
        received.incrementAndGet();
        if (latencyMs > 0) {
            try {
                Thread.sleep(latencyMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        boolean lost = ThreadLocalRandom.current().nextDouble() < dropRate;
        if (lost && ThreadLocalRandom.current().nextBoolean()) {
            // message perdu en route : il n'est jamais traité
            lostRequests.incrementAndGet();
            log.debug("Chaos : message perdu ({})", http.getRequestURI());
            ((HttpServletResponse) response).sendError(503, "chaos : message perdu");
            return;
        }
        chain.doFilter(request, response);
        if (lost) {
            // message traité, mais la réponse se perd : l'expéditeur le renverra (doublon)
            lostReplies.incrementAndGet();
            log.debug("Chaos : réponse perdue ({})", http.getRequestURI());
            ((HttpServletResponse) response).sendError(503, "chaos : réponse perdue");
        }
    }
}
