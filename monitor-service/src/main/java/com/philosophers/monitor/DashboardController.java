package com.philosophers.monitor;

import java.util.List;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
public class DashboardController {

    // on n'affiche que les violations les plus récentes
    private static final int MAX_VIOLATIONS_SHOWN = 20;
    private static final int MAX_SERVICE_ORDER_SHOWN = 60;

    private final MonitorService monitorService;

    public DashboardController(MonitorService monitorService) {
        this.monitorService = monitorService;
    }

    @GetMapping("/")
    public String dashboard(Model model) {
        List<Violation> violations = monitorService.violations();
        List<Integer> order = monitorService.serviceOrder();
        model.addAttribute("philosophers", monitorService.philosophers());
        model.addAttribute("serviceOrder",
                order.subList(0, Math.min(order.size(), MAX_SERVICE_ORDER_SHOWN)));
        model.addAttribute("serviceCount", order.size());
        model.addAttribute("violationCount", violations.size());
        model.addAttribute("violations", violations.subList(
                Math.max(0, violations.size() - MAX_VIOLATIONS_SHOWN), violations.size()));
        model.addAttribute("events", monitorService.lastEvents());
        return "dashboard";
    }
}
