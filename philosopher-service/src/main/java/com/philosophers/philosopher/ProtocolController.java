package com.philosophers.philosopher;

import com.philosophers.common.ReleaseMessage;
import com.philosophers.common.RequestMessage;
import com.philosophers.common.TokenMessage;
import com.philosophers.common.TokenNodeState;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Mode TOKEN : messages reçus des autres philosophes.
 * Le contrôleur ne touche pas à l'état : il dépose le message dans la file du TokenNode
 * et répond tout de suite. Le thread du protocole le traitera dans l'ordre d'arrivée.
 */
@RestController
@RequestMapping("/protocol")
@ConditionalOnProperty(name = "philosopher.mode", havingValue = "TOKEN")
public class ProtocolController {

    private final TokenNode node;

    public ProtocolController(TokenNode node) {
        this.node = node;
    }

    @PostMapping("/request")
    public void request(@RequestBody RequestMessage message) {
        node.deliver(message);
    }

    @PostMapping("/token")
    public void token(@RequestBody TokenMessage message) {
        node.deliver(message);
    }

    @PostMapping("/release")
    public void release(@RequestBody ReleaseMessage message) {
        node.deliver(message);
    }

    /** État pour le tableau de bord : jetons détenus, demande en cours, file. */
    @GetMapping("/state")
    public TokenNodeState state() {
        return node.snapshot();
    }
}
