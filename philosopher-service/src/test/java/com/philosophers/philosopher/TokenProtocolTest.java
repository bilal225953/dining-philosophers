package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.philosophers.common.EventType;
import com.philosophers.common.LamportClock;
import com.philosophers.common.PhilosopherEvent;
import com.philosophers.common.ProtocolMessage;
import com.philosophers.philosopher.ForkAssignment.Assignment;
import com.philosophers.philosopher.PhilosopherProperties.Mode;
import com.philosophers.philosopher.PhilosopherProperties.Range;
import com.philosophers.supervisor.SupervisorProperties;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Le protocole à jetons avec plusieurs philosophes, reliés par un réseau en mémoire.
 * Les vraies classes sont utilisées (PhilosopherLoop, TokenForkStrategy, TokenNode) ;
 * seul le transport HTTP est remplacé (voir TokenHttpTest pour le transport réel).
 */
@Timeout(60)
class TokenProtocolTest {

    private static final Range FAST = new Range(0, 2);

    private static int sum(Map<Integer, Integer> meals) {
        return meals.values().stream().mapToInt(Integer::intValue).sum();
    }

    /**
     * 5 philosophes affamés dès le départ (réflexion de 0 à 2 ms), 40 repas chacun.
     * Les messages subissent des délais aléatoires, donc arrivent parfois dans le désordre.
     * Les événements sont rejoués dans l'ordre de Lamport à travers le vrai vérificateur du moniteur.
     */
    @Test
    void fiveHungryPhilosophersEat200MealsWithoutViolationOrDeadlock() throws InterruptedException {
        TokenTable table = new TokenTable(5, 40, FAST, FAST, Assignment.NEIGHBOR);

        int finished = table.runAll(30_000);

        assertEquals(5, finished, "tous les philosophes finissent : pas d'interblocage");
        assertEquals(200, sum(table.monitor.mealsPerPhilosopher()));
        assertEquals(0, table.monitor.violationsInLamportOrder(), "aucune violation dans l'ordre de Lamport");
    }

    @Test
    void rotatingAssignmentEats200MealsWithoutViolation() throws InterruptedException {
        TokenTable table = new TokenTable(5, 40, FAST, FAST, Assignment.ROTATING);

        int finished = table.runAll(30_000);

        assertEquals(5, finished);
        assertEquals(200, sum(table.monitor.mealsPerPhilosopher()));
        assertEquals(0, table.monitor.violationsInLamportOrder());
    }

    /** Chaque philosophe garde Fi et prend la seconde fourchette la moins demandée dans sa file. */
    @Test
    void leastContendedAssignmentEats200MealsWithoutViolation() throws InterruptedException {
        TokenTable table = new TokenTable(5, 40, FAST, FAST, Assignment.LEAST_CONTENDED);

        int finished = table.runAll(30_000);

        assertEquals(5, finished);
        assertEquals(200, sum(table.monitor.mealsPerPhilosopher()));
        assertEquals(0, table.monitor.violationsInLamportOrder());
    }

    /**
     * Débit des trois affectations en TOKEN, mêmes réglages que tokenIsFairerThanLocked (réflexion 0 à 2 ms,
     * repas 5 à 10 ms, 3 s sans fin). Les résultats de plusieurs exécutions sont dans docs/results/partie-3-3.md.
     */
    @Test
    void comparesThroughputOfNeighborRotatingAndLeastContended() throws InterruptedException {
        Fairness.warmUp();
        for (Assignment assignment : Assignment.values()) {
            TokenTable table = new TokenTable(5, 0, FAST, new Range(5, 10), assignment);
            Map<Integer, Integer> meals = Fairness.mealsDuring(table.loops, table.monitor, 3000);
            table.network.stop();
            // part des repas pris avec le voisin de droite F(i+1), la seule fourchette partagée avec un seul autre
            List<PhilosopherEvent> eating = table.monitor.inArrivalOrder().stream()
                    .filter(e -> e.type() == EventType.EATING).toList();
            long withNeighbor = eating.stream().filter(e -> e.forks().get(1) == (e.philosopherId() + 1) % 5).count();
            System.out.printf("[affectation] %-15s : %s, total %d, écart max - min = %.0f %%, voisin de droite %.0f %%%n",
                    assignment, meals, Fairness.total(meals), Fairness.spreadPercent(meals),
                    100.0 * withNeighbor / Math.max(1, eating.size()));
            assertEquals(5, meals.size(), assignment + " : chacun a mangé");
            assertEquals(0, table.monitor.violationsInLamportOrder(), assignment + " : aucune violation");
        }
    }

    // ===================== N = 3, pas à pas =====================

    /** Réseau manuel : les messages attendent dans une file, le test décide quand les livrer. */
    private static class ManualNetwork {
        record Envelope(int to, ProtocolMessage message) {
        }

        final List<TokenNode> nodes = new ArrayList<>();
        final Deque<Envelope> inFlight = new ArrayDeque<>();

        /** Livre tous les messages, y compris ceux produits en chemin, jusqu'à ce que plus rien ne bouge. */
        void deliverAll() {
            nodes.forEach(TokenNode::processPending);
            while (!inFlight.isEmpty()) {
                Envelope e = inFlight.poll();
                nodes.get(e.to()).deliver(e.message());
                nodes.get(e.to()).processPending();
            }
        }
    }

    /**
     * Le cas d'école de l'interblocage : 3 philosophes, chacun tient le jeton de sa fourchette
     * Fi et veut aussi F(i+1), que tient son voisin. Les trois demandes ont le même ts (1) :
     * la priorité se décide par le numéro, (1, P0) < (1, P1) < (1, P2).
     * Résultat attendu (voir docs/protocole-tokens.md) : P0 mange, puis P1, puis P2.
     */
    @Test
    void threePhilosophersEachHoldingTheirOwnTokenDoNotDeadlock() {
        ManualNetwork net = new ManualNetwork();
        for (int id = 0; id < 3; id++) {
            net.nodes.add(new TokenNode(id, 3, new LamportClock(),
                    (to, message) -> net.inFlight.add(new ManualNetwork.Envelope(to, message))));
        }
        TokenNode p0 = net.nodes.get(0);
        TokenNode p1 = net.nodes.get(1);
        TokenNode p2 = net.nodes.get(2);

        // les trois ont faim en même temps, chacun avec son propre jeton
        CountDownLatch p0Eats = p0.requestForks(new int[] {0, 1});
        CountDownLatch p1Eats = p1.requestForks(new int[] {1, 2});
        CountDownLatch p2Eats = p2.requestForks(new int[] {2, 0});
        net.deliverAll();

        // P1 a cédé F1 à P0 (plus prioritaire), P2 a cédé F2 à P1, P0 a gardé F0 : P0 mange
        assertEquals("EATING", p0.snapshot().state());
        assertEquals(Map.of(0, 0L, 1, 1L), p0.snapshot().tokens());
        assertEquals(Map.of(2, 1L), p1.snapshot().tokens());
        assertEquals(Map.of(), p2.snapshot().tokens());
        assertEquals(1, p1Eats.getCount());
        assertEquals(1, p2Eats.getCount());
        assertEquals(1, p0.snapshot().currentRequest().ts());   // les trois tickets valent 1
        assertEquals(1, p2.snapshot().currentRequest().ts());

        // P0 a fini : F1 part chez P1 (qui mange), F0 chez P2
        p0.releaseForks();
        net.deliverAll();
        assertEquals(0, p1Eats.getCount());
        assertEquals(Map.of(1, 2L, 2, 1L), p1.snapshot().tokens());
        assertEquals(Map.of(0, 1L), p2.snapshot().tokens());

        // P1 a fini : F2 part chez P2, qui mange à son tour
        p1.releaseForks();
        net.deliverAll();
        assertEquals(0, p2Eats.getCount());
        assertEquals(Map.of(0, 1L, 2, 2L), p2.snapshot().tokens());
        assertEquals(0, p0Eats.getCount());
    }

    // ===================== équité : TOKEN comparé à LOCKED =====================

    /**
     * Mêmes réglages que measuresResidualStarvationWithLocked (réflexion 0 à 2 ms, repas 5 à 10 ms),
     * pendant 3 s. Avec LOCKED, celui qui redemande au bon moment gagne ; avec TOKEN, la file
     * triée par ticket de Lamport sert les demandes dans l'ordre : l'écart doit être plus faible.
     */
    @Test
    void tokenIsFairerThanLocked() throws InterruptedException {
        Range eat = new Range(5, 10);

        TokenTable token = new TokenTable(5, 0, FAST, eat, Assignment.NEIGHBOR);
        Map<Integer, Integer> tokenMeals = Fairness.mealsDuring(token.loops, token.monitor, 3000);
        token.network.stop();

        Table locked = new Table(SupervisorProperties.Mode.LOCKED, 0, Mode.LOCKED, 5, 0, FAST, eat, 0);
        Map<Integer, Integer> lockedMeals = Fairness.mealsDuring(locked.loops, locked.monitor, 3000);

        System.out.printf("[équité] TOKEN  : %s, écart max - min = %.0f %%%n", tokenMeals, Fairness.spreadPercent(tokenMeals));
        System.out.printf("[équité] LOCKED : %s, écart max - min = %.0f %%%n", lockedMeals, Fairness.spreadPercent(lockedMeals));

        assertEquals(5, tokenMeals.size(), "chacun a mangé");
        assertEquals(0, token.monitor.violationsInLamportOrder());
        assertTrue(Fairness.spreadPercent(tokenMeals) <= 5,
                "TOKEN : écart de " + Fairness.spreadPercent(tokenMeals) + " % entre philosophes");
    }
}
