package com.philosophers.philosopher;

import com.philosophers.common.LamportClock;
import com.philosophers.philosopher.ForkAssignment.Assignment;
import com.philosophers.philosopher.PhilosopherProperties.Mode;
import com.philosophers.philosopher.PhilosopherProperties.Range;
import java.util.ArrayList;
import java.util.List;

/** Une table de N philosophes en mode TOKEN, reliés par un réseau en mémoire, pour les tests. */
class TokenTable {

    final InMemoryNetwork network = new InMemoryNetwork(500);   // jusqu'à 0,5 ms par message
    final RecordingMonitor monitor = new RecordingMonitor();
    final List<PhilosopherLoop> loops = new ArrayList<>();

    TokenTable(int n, int meals, Range think, Range eat, Assignment assignment) {
        for (int id = 0; id < n; id++) {
            PhilosopherProperties props = Table.props(id, n, meals, Mode.TOKEN, think, eat, 0);
            LamportClock clock = new LamportClock();
            TokenNode node = new TokenNode(id, n, clock, network.outbox());
            network.nodes.add(node);
            node.start();
            loops.add(new PhilosopherLoop(props, new TokenForkStrategy(node),
                    new ForkAssignment(props, assignment, node), monitor, clock));
        }
    }

    /** Lance toutes les boucles, attend leur fin (au plus timeoutMs) et renvoie le nombre de boucles finies. */
    int runAll(long timeoutMs) throws InterruptedException {
        List<Thread> threads = new ArrayList<>();
        for (PhilosopherLoop loop : loops) {
            Thread t = new Thread(loop::run);
            threads.add(t);
            t.start();
        }
        long deadline = System.currentTimeMillis() + timeoutMs;
        int finished = 0;
        for (Thread t : threads) {
            t.join(Math.max(1, deadline - System.currentTimeMillis()));
            if (!t.isAlive()) {
                finished++;
            }
        }
        threads.forEach(Thread::interrupt);
        network.stop();
        return finished;
    }
}
