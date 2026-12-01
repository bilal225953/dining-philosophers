package com.philosophers.philosopher;

import com.philosophers.philosopher.PhilosopherProperties.Mode;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Lance la boucle du philosophe dans son propre thread une fois l'application démarrée.
 * philosopher.autostart=false la désactive (tests).
 */
@Component
@ConditionalOnProperty(name = "philosopher.autostart", havingValue = "true", matchIfMissing = true)
public class PhilosopherRunner implements ApplicationRunner {

    private final PhilosopherLoop loop;
    private final MonitorClient monitor;
    private final SupervisorClient supervisor;
    private final PeerClient peers;
    private final PhilosopherProperties props;
    // transport KAFKA : rien n'oblige les autres à être là, Kafka garde les messages
    private final boolean kafka;

    public PhilosopherRunner(PhilosopherLoop loop, MonitorClient monitor, SupervisorClient supervisor,
                             PeerClient peers, PhilosopherProperties props,
                             @Value("${philosopher.transport:HTTP}") String transport) {
        this.loop = loop;
        this.monitor = monitor;
        this.supervisor = supervisor;
        this.peers = peers;
        this.props = props;
        this.kafka = "KAFKA".equalsIgnoreCase(transport);
    }

    @Override
    public void run(ApplicationArguments args) {
        // thread séparé : le démarrage de Spring ne doit pas être bloqué par la boucle
        new Thread(() -> {
            try {
                monitor.waitForMonitor(60);
                if (props.mode() == Mode.NAIVE || props.mode() == Mode.UNSAFE || props.mode() == Mode.LOCKED) {
                    supervisor.waitForSupervisor(60);
                }
                if (props.mode() == Mode.TOKEN && !kafka) {
                    // les demandes sont diffusées à tous : on attend que tout le monde soit inscrit
                    peers.waitForPeers(props.count(), 60);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            loop.run();
        }, "philosopher-" + props.id()).start();
    }
}
