package com.philosophers.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.philosophers.philosopher.ForkAssignment.Assignment;
import com.philosophers.philosopher.PhilosopherProperties.Mode;
import com.philosophers.philosopher.PhilosopherProperties.Range;
import com.philosophers.supervisor.SupervisorProperties;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Équité comparée des trois solutions sûres, mêmes réglages que measuresResidualStarvationWithLocked :
 * 5 philosophes, réflexion 0 à 2 ms, repas 5 à 10 ms, 3 s sans fin chacune.
 *  - LOCKED : verrou, pas de file : celui qui redemande au bon moment gagne ;
 *  - FAIR : verrou équitable et file servie dans l'ordre d'arrivée, toujours avec un superviseur ;
 *  - TOKEN : pas de superviseur, file triée par ticket de Lamport chez chaque philosophe.
 * Les résultats de plusieurs exécutions sont dans docs/results/parties-2-3.md.
 */
@Timeout(60)
class FairnessComparisonTest {

    private static final Range THINK = new Range(0, 2);
    private static final Range EAT = new Range(5, 10);

    private static Map<Integer, Integer> supervised(SupervisorProperties.Mode supervisorMode, Mode mode)
            throws InterruptedException {
        Table table = new Table(supervisorMode, 0, mode, 5, 0, THINK, EAT, 0);
        Map<Integer, Integer> meals = Fairness.mealsDuring(table.loops, table.monitor, 3000);
        assertEquals(0, table.monitor.violationsInLamportOrder(), mode + " : aucune violation");
        return meals;
    }

    private static void print(String mode, Map<Integer, Integer> meals) {
        System.out.printf("[équité] %-6s : %s, total %d, écart max - min = %.0f %%%n",
                mode, meals, Fairness.total(meals), Fairness.spreadPercent(meals));
    }

    @Test
    void comparesMealSpreadOfLockedFairAndToken() throws InterruptedException {
        Fairness.warmUp();
        Map<Integer, Integer> locked = supervised(SupervisorProperties.Mode.LOCKED, Mode.LOCKED);
        Map<Integer, Integer> fair = supervised(SupervisorProperties.Mode.FAIR, Mode.FAIR);

        TokenTable tokenTable = new TokenTable(5, 0, THINK, EAT, Assignment.NEIGHBOR);
        Map<Integer, Integer> token = Fairness.mealsDuring(tokenTable.loops, tokenTable.monitor, 3000);
        tokenTable.network.stop();
        assertEquals(0, tokenTable.monitor.violationsInLamportOrder());

        print("LOCKED", locked);
        print("FAIR", fair);
        print("TOKEN", token);

        assertEquals(5, fair.size(), "FAIR : chacun a mangé");
        assertTrue(Fairness.spreadPercent(fair) <= 10, "FAIR : écart de " + Fairness.spreadPercent(fair) + " %");
    }
}
