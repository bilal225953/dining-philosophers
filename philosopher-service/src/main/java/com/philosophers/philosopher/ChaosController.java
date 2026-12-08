package com.philosophers.philosopher;

import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Réglage à chaud de l'injection de pannes (profil "chaos" seulement : sans lui, ces routes
 * n'existent pas et répondent 404). Exemples :
 *   curl -X POST 'localhost:8102/admin/latency?ms=300'
 *   curl -X POST 'localhost:8102/admin/drop-rate?p=0.3'
 *   curl localhost:8102/admin/chaos
 */
@RestController
@RequestMapping("/admin")
@Profile("chaos")
public class ChaosController {

    private final Chaos chaos;

    public ChaosController(Chaos chaos) {
        this.chaos = chaos;
    }

    @PostMapping("/latency")
    public Chaos.State latency(@RequestParam long ms) {
        if (ms < 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "ms doit être positif");
        }
        chaos.setLatencyMs(ms);
        return chaos.state();
    }

    @PostMapping("/drop-rate")
    public Chaos.State dropRate(@RequestParam double p) {
        if (p < 0 || p > 1) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "p doit être entre 0 et 1");
        }
        chaos.setDropRate(p);
        return chaos.state();
    }

    @GetMapping("/chaos")
    public Chaos.State state() {
        return chaos.state();
    }
}
