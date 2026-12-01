package com.philosophers.monitor;

/** Deux philosophes qui mangent en même temps avec une fourchette commune. */
public record Violation(int firstPhilosopher, int secondPhilosopher, int fork, long lamport) {

    public String describe() {
        return "P" + firstPhilosopher + " et P" + secondPhilosopher
                + " mangent en même temps avec la fourchette F" + fork
                + " (lamport " + lamport + ")";
    }
}
