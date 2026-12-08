package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.philosophers.common.LamportClock;
import com.philosophers.philosopher.PhilosopherProperties.Mode;
import com.philosophers.philosopher.PhilosopherProperties.Range;
import com.philosophers.supervisor.ForkService;
import com.philosophers.supervisor.SupervisorProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Étape 2 : horloges de Lamport causales entre philosophes et superviseur.
 * Propriété vérifiée : "A rend la fourchette" précède toujours "B prend la fourchette"
 * dans l'ordre (lamport, philosopherId) du moniteur.
 */
@Timeout(30)
class LamportCausalityTest {

    private static final Range FAST = new Range(0, 2);

    /**
     * A (P0) a une horloge très en avance (100), B (P1) part de 0.
     * Sans échange d'horloge avec le superviseur, le EATING de B aurait une horloge
     * d'environ 3, donc serait classé AVANT le DONE de A (101) : faux chevauchement.
     */
    private void checkDoneOfABeforeEatingOfB(SupervisorProperties.Mode supervisorMode, Mode mode)
            throws InterruptedException {
        InProcessSupervisor supervisor = new InProcessSupervisor(
                new ForkService(new SupervisorProperties(supervisorMode, 5, 0, 3000), new LamportClock()));
        LamportClock clockA = new LamportClock(100);
        LamportClock clockB = new LamportClock(0);
        ForkStrategy a = strategy(mode, Table.props(0, 5, 1, mode, FAST, FAST, 0), supervisor, clockA);
        ForkStrategy b = strategy(mode, Table.props(1, 5, 1, mode, FAST, FAST, 0), supervisor, clockB);

        a.acquire(new int[] {0, 1});
        long doneA = clockA.tick();          // A envoie DONE
        a.release(new int[] {0, 1});         // A rend F1
        b.acquire(new int[] {1, 2});         // B prend F1
        long eatingB = clockB.tick();        // B envoie EATING

        assertTrue(eatingB > doneA, "EATING de B (" + eatingB + ") doit suivre DONE de A (" + doneA + ")");
    }

    private static ForkStrategy strategy(Mode mode, PhilosopherProperties props, SupervisorClient s, LamportClock c) {
        return mode == Mode.NAIVE ? new NaiveForkStrategy(props, s, c) : new PairForkStrategy(props, s, c);
    }

    @Test
    void releaseByAPrecedesTakeByBInLockedMode() throws InterruptedException {
        checkDoneOfABeforeEatingOfB(SupervisorProperties.Mode.LOCKED, Mode.LOCKED);
    }

    @Test
    void releaseByAPrecedesTakeByBInNaiveMode() throws InterruptedException {
        checkDoneOfABeforeEatingOfB(SupervisorProperties.Mode.NAIVE, Mode.NAIVE);
    }

    /**
     * 5 philosophes LOCKED, 40 repas chacun (200 repas), et un moniteur qui ne renvoie pas
     * d'horloge : seul le superviseur relie les horloges des philosophes.
     * Rejoués dans l'ordre (lamport, philosopherId) à travers le vérificateur du moniteur,
     * les événements ne montrent aucun chevauchement.
     * Contrôle : si le philosophe ignore l'horloge du superviseur, ce test trouve environ
     * 50 faux chevauchements (essayé en commentant la fusion dans SupervisedForkStrategy).
     */
    @Test
    void twoHundredMealsShowNoOverlapInLamportOrder() throws InterruptedException {
        Table table = new Table(SupervisorProperties.Mode.LOCKED, 0, Mode.LOCKED, 5, 40, FAST, FAST, 0);

        int finished = table.runAll(20_000);

        assertEquals(5, finished, "tous les philosophes doivent finir (pas d'interblocage)");
        assertEquals(200, table.monitor.mealsPerPhilosopher().values().stream().mapToInt(Integer::intValue).sum());
        assertEquals(0, table.monitor.violationsInLamportOrder());
    }
}
