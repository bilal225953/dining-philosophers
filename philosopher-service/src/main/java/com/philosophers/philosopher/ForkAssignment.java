package com.philosophers.philosopher;

import com.philosophers.common.RequestMessage;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Choisit les deux fourchettes d'un philosophe pour un repas donné. */
@Component
public class ForkAssignment {

    public enum Assignment { NEIGHBOR, ROTATING, LEAST_CONTENDED }

    private final PhilosopherProperties props;
    private final Assignment assignment;
    // LEAST_CONTENDED : la file de demandes du protocole à jetons (mode TOKEN seulement)
    private final TokenNode node;

    @Autowired
    public ForkAssignment(PhilosopherProperties props,
                          @Value("${forks.assignment:NEIGHBOR}") Assignment assignment,
                          ObjectProvider<TokenNode> node) {
        this(props, assignment, node.getIfAvailable());
    }

    public ForkAssignment(PhilosopherProperties props, Assignment assignment) {
        this(props, assignment, (TokenNode) null);
    }

    public ForkAssignment(PhilosopherProperties props, Assignment assignment, TokenNode node) {
        if (assignment == Assignment.LEAST_CONTENDED && node == null) {
            throw new IllegalStateException("forks.assignment=LEAST_CONTENDED demande philosopher.mode=TOKEN : "
                    + "la seconde fourchette est choisie d'après la file de demandes du protocole à jetons");
        }
        this.props = props;
        this.assignment = assignment;
        this.node = node;
    }

    /**
     * @param meal numéro du repas, à partir de 1
     * @return les deux fourchettes
     *   NEIGHBOR : Fi et F((i+1) mod N)
     *   ROTATING : Fi et F((i + 1 + ((meal-1) mod (N-1))) mod N), le voisin change à chaque repas
     *   LEAST_CONTENDED : Fi et la fourchette la moins demandée dans ma file de demandes
     */
    public int[] forksFor(int meal) {
        int i = props.id();
        int n = props.count();
        int other = switch (assignment) {
            case NEIGHBOR -> (i + 1) % n;
            case ROTATING -> (i + 1 + ((meal - 1) % (n - 1))) % n;
            case LEAST_CONTENDED -> leastContended(i, n);
        };
        return new int[] {i, other};
    }

    /**
     * Compte, pour chaque fourchette, les demandes des autres en attente dans ma file qui la veulent,
     * et renvoie la moins demandée (autre que Fi). À égalité, la plus petite.
     * La file vient du dernier état publié par le TokenNode : une photo, sans verrou.
     */
    private int leastContended(int i, int n) {
        int[] demand = new int[n];
        for (RequestMessage request : node.snapshot().queue()) {
            if (request.from() != i) {
                for (int fork : request.forks()) {
                    demand[fork]++;
                }
            }
        }
        int best = -1;
        for (int fork = 0; fork < n; fork++) {
            if (fork != i && (best == -1 || demand[fork] < demand[best])) {
                best = fork;
            }
        }
        return best;
    }
}
