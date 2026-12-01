package com.philosophers.common;

/** Les types d'événements envoyés par un philosophe au moniteur. */
public enum EventType {
    HUNGRY,    // le philosophe a faim
    EATING,    // il commence à manger (il tient ses deux fourchettes)
    DONE,      // il a fini de manger (avant de rendre les fourchettes)
    FINISHED   // il a fini tous ses repas
}
