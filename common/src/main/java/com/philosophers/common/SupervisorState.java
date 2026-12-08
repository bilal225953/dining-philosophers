package com.philosophers.common;

import java.util.List;

/**
 * État du superviseur (GET /forks), lu par le tableau de bord du moniteur.
 *
 * @param mode         naive, unsafe, locked ou fair
 * @param owners       propriétaire de chaque fourchette (indice = numéro de fourchette, null = libre)
 * @param servedOrder  philosophes dans l'ordre où ils ont obtenu leurs deux fourchettes
 * @param waiting      mode fair : philosophes en file d'attente, dans l'ordre d'arrivée (vide sinon)
 */
public record SupervisorState(String mode, List<Integer> owners, List<Integer> servedOrder, List<Integer> waiting) {
}
