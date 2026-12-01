package com.philosophers.common;

import java.util.List;

/**
 * État du superviseur (GET /forks), lu par le tableau de bord du moniteur.
 *
 * @param mode         naive, unsafe ou locked
 * @param owners       propriétaire de chaque fourchette (indice = numéro de fourchette, null = libre)
 * @param servedOrder  philosophes dans l'ordre où ils ont obtenu leurs deux fourchettes
 */
public record SupervisorState(String mode, List<Integer> owners, List<Integer> servedOrder) {
}
