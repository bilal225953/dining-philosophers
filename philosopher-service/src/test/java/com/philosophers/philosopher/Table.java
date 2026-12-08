package com.philosophers.philosopher;

import com.philosophers.common.LamportClock;
import com.philosophers.philosopher.ForkAssignment.Assignment;
import com.philosophers.philosopher.PhilosopherProperties.Mode;
import com.philosophers.philosopher.PhilosopherProperties.Range;
import com.philosophers.supervisor.ForkService;
import com.philosophers.supervisor.SupervisorProperties;
import java.util.ArrayList;
import java.util.List;

/** Une table de N philosophes branchés sur un superviseur en mémoire, pour les tests. */
class Table {

    final ForkService supervisor;
    final InProcessSupervisor client;
    final RecordingMonitor monitor = new RecordingMonitor();
    final List<PhilosopherLoop> loops = new ArrayList<>();
    final List<ForkStrategy> strategies = new ArrayList<>();

    Table(SupervisorProperties.Mode supervisorMode, long unsafeDelayMs, Mode mode, int n, int meals,
          Range think, Range eat, long naivePauseMs) {
        supervisor = new ForkService(new SupervisorProperties(supervisorMode, n, unsafeDelayMs, 3000), new LamportClock());
        client = new InProcessSupervisor(supervisor);
        for (int id = 0; id < n; id++) {
            PhilosopherProperties props = props(id, n, meals, mode, think, eat, naivePauseMs);
            LamportClock clock = new LamportClock();
            ForkStrategy strategy = mode == Mode.NAIVE
                    ? new NaiveForkStrategy(props, client, clock)
                    : new PairForkStrategy(props, client, clock);
            strategies.add(strategy);
            loops.add(new PhilosopherLoop(props, strategy, new ForkAssignment(props, Assignment.NEIGHBOR),
                    monitor, clock));
        }
    }

    static PhilosopherProperties props(int id, int n, int meals, Mode mode, Range think, Range eat,
                                       long naivePauseMs) {
        // poll-ms = 1 : un refus est réessayé presque tout de suite
        return new PhilosopherProperties(id, n, meals, think, eat, mode, 1, naivePauseMs, 1);
    }

    /** Lance toutes les boucles et attend leur fin (au plus timeoutMs). Renvoie le nombre de boucles finies. */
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
        for (Thread t : threads) {
            t.join(2000);
        }
        return finished;
    }
}
