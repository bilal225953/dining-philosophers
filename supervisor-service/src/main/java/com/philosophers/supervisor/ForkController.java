package com.philosophers.supervisor;

import com.philosophers.common.ForkReply;
import com.philosophers.common.ForkRequest;
import com.philosophers.common.SupervisorState;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** API REST du superviseur. Toute la logique est dans ForkService. */
@RestController
public class ForkController {

    private final ForkService forkService;

    public ForkController(ForkService forkService) {
        this.forkService = forkService;
    }

    /** État complet (mode, propriétaires, ordre de service) pour le tableau de bord. */
    @GetMapping("/forks")
    public SupervisorState state() {
        return forkService.state();
    }

    /** La fourchette est-elle libre ? L'horloge du philosophe passe en paramètre. */
    @GetMapping("/forks/{id}")
    public ForkReply check(@PathVariable int id,
                           @RequestParam(defaultValue = "-1") int philosopherId,
                           @RequestParam(defaultValue = "0") long lamport) {
        return forkService.check(id, new ForkRequest(philosopherId, List.of(id), lamport));
    }

    @PostMapping("/forks/{id}/take")
    public ForkReply take(@PathVariable int id, @RequestBody ForkRequest request) {
        return forkService.take(id, request);
    }

    @PostMapping("/forks/{id}/release")
    public ForkReply release(@PathVariable int id, @RequestBody ForkRequest request) {
        return forkService.release(id, request);
    }

    @PostMapping("/forks/take-pair")
    public ForkReply takePair(@RequestBody ForkRequest request) {
        return forkService.takePair(request);
    }

    @PostMapping("/forks/release-pair")
    public ForkReply releasePair(@RequestBody ForkRequest request) {
        return forkService.releasePair(request);
    }

    /** Le philosophe a fini tous ses repas. */
    @PostMapping("/finished")
    public ForkReply finished(@RequestBody ForkRequest request) {
        return forkService.finished(request);
    }
}
