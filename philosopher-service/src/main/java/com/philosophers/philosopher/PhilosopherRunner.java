package com.philosophers.philosopher;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/** Lance la boucle du philosophe dans son propre thread une fois l'application démarrée. */
@Component
public class PhilosopherRunner implements ApplicationRunner {

    private final PhilosopherLoop loop;
    private final MonitorClient monitor;
    private final PhilosopherProperties props;

    public PhilosopherRunner(PhilosopherLoop loop, MonitorClient monitor, PhilosopherProperties props) {
        this.loop = loop;
        this.monitor = monitor;
        this.props = props;
    }

    @Override
    public void run(ApplicationArguments args) {
        // thread séparé : le démarrage de Spring ne doit pas être bloqué par la boucle
        new Thread(() -> {
            try {
                monitor.waitForMonitor(60);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            loop.run();
        }, "philosopher-" + props.id()).start();
    }
}
