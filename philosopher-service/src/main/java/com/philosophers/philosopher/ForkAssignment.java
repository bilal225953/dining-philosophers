package com.philosophers.philosopher;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Choisit les deux fourchettes d'un philosophe pour un repas donné. */
@Component
public class ForkAssignment {

    public enum Assignment { NEIGHBOR, ROTATING }

    private final PhilosopherProperties props;
    private final Assignment assignment;

    public ForkAssignment(PhilosopherProperties props,
                          @Value("${forks.assignment:NEIGHBOR}") Assignment assignment) {
        this.props = props;
        this.assignment = assignment;
    }

    /**
     * @param meal numéro du repas, à partir de 1
     * @return les deux fourchettes
     *   NEIGHBOR : Fi et F((i+1) mod N)
     *   ROTATING : Fi et F((i + 1 + ((meal-1) mod (N-1))) mod N), le voisin change à chaque repas
     */
    public int[] forksFor(int meal) {
        int i = props.id();
        int n = props.count();
        int other = switch (assignment) {
            case NEIGHBOR -> (i + 1) % n;
            case ROTATING -> (i + 1 + ((meal - 1) % (n - 1))) % n;
        };
        return new int[] {i, other};
    }
}
