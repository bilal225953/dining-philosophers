package com.philosophers.monitor;

import com.philosophers.common.SupervisorState;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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

    public DashboardController(MonitorService monitorService, SupervisorStateClient supervisorClient) {
        this.monitorService = monitorService;
        this.supervisorClient = supervisorClient;
    }

    @GetMapping("/")
    public String dashboard(Model model) {
        List<Violation> violations = monitorService.violations();
        List<Integer> order = monitorService.serviceOrder();
        List<PhilosopherView> philosophers = monitorService.philosophers();
        String mode = monitorService.mode();
        // en SPOILED il n'y a pas de superviseur
        SupervisorState supervisor = "SPOILED".equals(mode) ? null : supervisorClient.fetch();
        Map<Integer, List<Integer>> held = heldForks(supervisor);

        model.addAttribute("mode", mode == null ? "inconnu" : mode);
        // en SPOILED les chevauchements sont attendus (aucune ressource partagée) : affichage neutre
        model.addAttribute("spoiled", "SPOILED".equals(mode));
        model.addAttribute("philosophers", philosophers);
        model.addAttribute("supervisor", supervisor);
        model.addAttribute("heldForks", held);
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
