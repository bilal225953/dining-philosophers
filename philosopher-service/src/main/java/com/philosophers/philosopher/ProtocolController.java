package com.philosophers.philosopher;

import com.philosophers.common.ProtocolMessage;
import com.philosophers.common.ReleaseMessage;
import com.philosophers.common.RequestMessage;
import com.philosophers.common.TokenMessage;
import com.philosophers.common.TokenNodeState;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Mode TOKEN : messages reçus des autres philosophes.
 * Le contrôleur ne touche pas à l'état : il dépose le message dans la file du TokenNode, que le
 * thread du protocole traite dans l'ordre d'arrivée. Il ne répond qu'une fois le message traité
 * et l'état sauvegardé : une réponse 200 veut dire "reçu et écrit sur disque". Sinon (503),
 * l'expéditeur réessaie, et le doublon éventuel est ignoré grâce à requestId et seq.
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
    public void request(@RequestBody RequestMessage message) throws InterruptedException {
        receive(message);
    }

    @PostMapping("/token")
    public void token(@RequestBody TokenMessage message) throws InterruptedException {
        receive(message);
    }

    @PostMapping("/release")
    public void release(@RequestBody ReleaseMessage message) throws InterruptedException {
        receive(message);
    }

    private void receive(ProtocolMessage message) throws InterruptedException {
        if (!node.receive(message)) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "message non traité à temps");
        }
    }

    /** État pour le tableau de bord : jetons détenus, demande en cours, file. */
    @GetMapping("/state")
    public TokenNodeState state() {
        return node.snapshot();
    }
}
