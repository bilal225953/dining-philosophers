package com.philosophers.monitor;

import com.philosophers.common.RequestMessage;
import com.philosophers.common.SupervisorState;
import com.philosophers.common.TokenNodeState;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
public class DashboardController {

    // on n'affiche que les violations les plus récentes
    private static final int MAX_VIOLATIONS_SHOWN = 20;
    private static final int MAX_SERVICE_ORDER_SHOWN = 60;

    private final MonitorService monitorService;
    private final SupervisorStateClient supervisorClient;
    private final TokenStateClient tokenClient;

    public DashboardController(MonitorService monitorService, SupervisorStateClient supervisorClient,
                               TokenStateClient tokenClient) {
        this.monitorService = monitorService;
        this.supervisorClient = supervisorClient;
        this.tokenClient = tokenClient;
    }

    @GetMapping("/")
    public String dashboard(Model model) {
        List<Violation> violations = monitorService.violations();
        List<Integer> order = monitorService.serviceOrder();
        List<PhilosopherView> philosophers = monitorService.philosophers();
        String mode = monitorService.mode();
        boolean token = "TOKEN".equals(mode);
        // le superviseur n'existe qu'en NAIVE, UNSAFE, LOCKED et FAIR ; en TOKEN on interroge les philosophes
        boolean supervised = mode != null && Set.of("NAIVE", "UNSAFE", "LOCKED", "FAIR").contains(mode);
        SupervisorState supervisor = supervised ? supervisorClient.fetch() : null;
        List<TokenNodeState> tokenStates = token ? tokenClient.fetchAll() : List.of();
        Map<Integer, List<Integer>> held = token ? heldTokens(tokenStates) : heldForks(supervisor);

        model.addAttribute("mode", mode == null ? "inconnu" : mode);
        // en SPOILED les chevauchements sont attendus (aucune ressource partagée) : affichage neutre
        model.addAttribute("spoiled", "SPOILED".equals(mode));
        model.addAttribute("philosophers", philosophers);
        model.addAttribute("supervisor", supervisor);
        model.addAttribute("heldForks", held);
        model.addAttribute("token", token);
        model.addAttribute("tokens", tokenHolders(tokenStates, philosophers.size()));
        model.addAttribute("requests", currentRequests(tokenStates));
        model.addAttribute("deadlock", isDeadlock(philosophers, held));
        model.addAttribute("serviceOrder",
                order.subList(0, Math.min(order.size(), MAX_SERVICE_ORDER_SHOWN)));
        model.addAttribute("serviceCount", order.size());
        model.addAttribute("violationCount", violations.size());
        model.addAttribute("violations", violations.subList(
                Math.max(0, violations.size() - MAX_VIOLATIONS_SHOWN), violations.size()));
        model.addAttribute("events", monitorService.lastEvents());
        return "dashboard";
    }

    /** philosophe -> fourchettes qu'il tient selon le superviseur. */
    private static Map<Integer, List<Integer>> heldForks(SupervisorState supervisor) {
        Map<Integer, List<Integer>> held = new TreeMap<>();
        if (supervisor == null) {
            return held;
        }
        for (int fork = 0; fork < supervisor.owners().size(); fork++) {
            Integer owner = supervisor.owners().get(fork);
            if (owner != null) {
                held.computeIfAbsent(owner, id -> new ArrayList<>()).add(fork);
            }
        }
        return held;
    }

    /** Mode TOKEN : philosophe -> fourchettes dont il détient le jeton. */
    static Map<Integer, List<Integer>> heldTokens(List<TokenNodeState> states) {
        Map<Integer, List<Integer>> held = new TreeMap<>();
        for (TokenView view : tokenHolders(states, 0)) {
            if (view.holder() != null) {
                held.computeIfAbsent(view.holder(), id -> new ArrayList<>()).add(view.fork());
            }
        }
        return held;
    }

    /**
     * Mode TOKEN : qui détient le jeton de chaque fourchette.
     * Les états sont lus l'un après l'autre : pendant un transfert, un jeton peut n'être chez personne
     * ("en transit"), ou chez l'ancien et le nouveau détenteur. Dans ce cas le plus grand seq est le plus récent.
     */
    static List<TokenView> tokenHolders(List<TokenNodeState> states, int knownPhilosophers) {
        int count = knownPhilosophers;
        for (TokenNodeState state : states) {
            count = Math.max(count, state.count());
        }
        List<TokenView> views = new ArrayList<>();
        for (int fork = 0; fork < count; fork++) {
            TokenView view = new TokenView(fork, null, -1);
            for (TokenNodeState state : states) {
                Long seq = state.tokens().get(fork);
                if (seq != null && seq > view.seq()) {
                    view = new TokenView(fork, state.philosopherId(), seq);
                }
            }
            views.add(view);
        }
        return views;
    }

    /** Mode TOKEN : philosophe -> sa demande en cours, par exemple "ts=12 : F1 et F2". */
    static Map<Integer, String> currentRequests(List<TokenNodeState> states) {
        Map<Integer, String> requests = new TreeMap<>();
        for (TokenNodeState state : states) {
            RequestMessage r = state.currentRequest();
            requests.put(state.philosopherId(), r == null ? "aucune"
                    : "ts=" + r.ts() + " : F" + r.forks().get(0) + " et F" + r.forks().get(1));
        }
        return requests;
    }

    /** Interblocage : tous les philosophes ont faim et chacun tient exactement une fourchette. */
    static boolean isDeadlock(List<PhilosopherView> philosophers, Map<Integer, List<Integer>> held) {
        if (philosophers.isEmpty()) {
            return false;
        }
        for (PhilosopherView p : philosophers) {
            List<Integer> forks = held.get(p.id());
            if (!"a faim".equals(p.state()) || forks == null || forks.size() != 1) {
                return false;
            }
        }
        return true;
    }
}
