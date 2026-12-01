package com.philosophers.monitor;

/**
 * Une case de la table des jetons du tableau de bord.
 *
 * @param fork   numéro de la fourchette
 * @param holder philosophe qui détient le jeton, null s'il est en transit (ou chez un philosophe injoignable)
 * @param seq    numéro de transfert du jeton chez ce détenteur
 */
public record TokenView(int fork, Integer holder, long seq) {

    public String label() {
        return holder == null ? "en transit" : "P" + holder + " (seq " + seq + ")";
    }
}
