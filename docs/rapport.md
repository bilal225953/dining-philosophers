---
title: "Le dîner des philosophes en microservices"
subtitle: "Rapport technique : du comportement naïf à l'exclusion mutuelle distribuée"
author: "Bilal Siriki Bamba"
date: "2 décembre 2026"
lang: fr
toc: true
toc-depth: 1
numbersections: false
---


# 1. Introduction et périmètre

Ce rapport décrit un projet de Master Informatique : le problème classique du dîner des philosophes, traité comme un système de microservices Spring Boot. Cinq philosophes pensent, ont faim, mangent, puis recommencent. Chacun a besoin de deux fourchettes pour manger, et chaque fourchette est partagée avec un voisin. Le sujet ([sujet.pdf](sujet.pdf)) demande d'aller du comportement naïf jusqu'à un protocole d'exclusion mutuelle entièrement distribué, en passant par les erreurs classiques : condition de course, interblocage, famine.

Le fil conducteur est simple. On part d'une version où tout est permis, on mesure ce qui casse, et on corrige une faille à la fois, en gardant à chaque étape un test qui prouve la faille puis un test qui prouve la correction.

**Périmètre.** La consigne de la professeure est que seules les notions vues en TP sont obligatoires. Le projet couvre donc :

| Partie du sujet | Contenu | Traitée |
|--------------|------------------------------------------------------------|--------------------------|
| 1 | Philosophes gâtés, moniteur, horloges de Lamport | oui |
| 2 | Superviseur naïf, failles recensées par des tests | oui |
| 3.1 et 3.2 | Section critique sans verrou, puis avec verrou | oui |
| 3.3 | Protocole distribué par jetons, sans superviseur | oui |
| 3.4 | Comparaison avec ZooKeeper | **hors périmètre** (évoquée en limites) |
| 4 | Tests unitaires et d'intégration | oui, en version ciblée |
| 5 | Master-Worker | **hors périmètre** |
| Kubernetes, CI/CD, supervision Prometheus | | **hors périmètre** |

En plus du sujet, et parce que ces notions ont été vues en TP : Eureka (découverte de services), Resilience4j (retry, circuit breaker, fallback), Kafka comme second transport, Docker et Docker Compose.

**Technologies.** Java 21, Maven (wrapper `mvnw`), Spring Boot 3.5, Spring Cloud, Spring Web avec `RestTemplate`, Thymeleaf, Spring Data JPA avec H2, Spring Kafka, JUnit 5 et Mockito. Le code principal fait environ 2 900 lignes de Java réparties en cinq modules. Le dépôt est publié sur GitHub avec un tag par session (`v1-base` à `v5-final`).

**Plan.** Les sections 2 à 7 suivent les parties du sujet. La section 8 présente la résilience, la section 9 Kafka et Docker, la section 10 la stratégie de test. Les sections 11 à 13 sont honnêtes sur les limites, les difficultés et l'usage de l'IA.

# 2. Architecture

## 2.1 Vue d'ensemble

```mermaid
flowchart TB
    PH["5 philosophes<br/>:8100 à :8104"]
    MON["monitor-service<br/>H2, vérificateur, dashboard<br/>:8090"]
    SUP["supervisor-service<br/>naive, unsafe, locked<br/>:8080"]
    EU["discovery-server<br/>Eureka :8761"]
    KF[("Kafka")]
    PH -- "événements" --> MON
    PH -- "take-pair, release-pair" --> SUP
    PH <-- "demandes et jetons<br/>(mode TOKEN)" --> PH
    PH -. "inscription, recherche" .-> EU
    MON -. inscription .-> EU
    SUP -. inscription .-> EU
    PH -. "transport KAFKA" .-> KF
    KF -. "transport KAFKA" .-> MON
    KF -. "transport KAFKA" .-> SUP
```

*Figure 1. Les services et leurs échanges. Les traits pleins sont les appels HTTP, les pointillés servent à la découverte (Eureka) ou au transport Kafka.*

## 2.2 Rôle de chaque service

| Module | Rôle | Port |
|-----------------|----------------------------------------------------------------------|-------------|
| `common` | Objets partagés : `PhilosopherEvent`, `EventType`, `LamportClock`, `ForkRequest`, `ForkReply`, messages du protocole à jetons (`RequestMessage`, `TokenMessage`, `ReleaseMessage`), noms de topics | n/a |
| `discovery-server` | Eureka : annuaire des services. Les philosophes s'y inscrivent avec la metadata `philosopherId` | 8761 |
| `monitor-service` | Reçoit les événements (HTTP ou Kafka), les stocke dans H2 via JPA, vérifie que deux voisins ne mangent jamais avec la même fourchette, affiche le dashboard Thymeleaf rafraîchi chaque seconde | 8090 |
| `supervisor-service` | Sait qui tient chaque fourchette (parties 2, 3.1, 3.2). Inutile en modes SPOILED et TOKEN | 8080 |
| `philosopher-service` | Un philosophe. La même application est lancée cinq fois, avec `philosopher.id` différent, port 8100 + id | 8100 à 8104 |

Aucun service ne connaît l'adresse d'un autre : tous passent par Eureka (`DiscoveryClient`). En transport Kafka, ils ne connaissent même plus que le nom d'un topic.

## 2.3 La boucle du philosophe et le pattern Strategy

La boucle est la même dans tous les modes (`PhilosopherLoop`) : réfléchir, `HUNGRY`, obtenir les fourchettes, `EATING`, manger, `DONE`, rendre les fourchettes, recommencer. Après `philosopher.meals` repas, il envoie `FINISHED`. Ce qui change d'un mode à l'autre est uniquement la façon d'obtenir et de rendre les fourchettes. C'est le cas d'école du pattern **Strategy** :

```mermaid
classDiagram
    direction TB
    class PhilosopherLoop {
        +run()
    }
    class ForkStrategy {
        <<interface>>
        +acquire(int[] forks)
        +release(int[] forks)
        +finished()
    }
    class SpoiledForkStrategy
    class NaiveForkStrategy
    class PairForkStrategy
    class TokenForkStrategy
    class ForkStrategyConfig {
        +forkStrategy() ForkStrategy
    }
    PhilosopherLoop --> ForkStrategy
    ForkStrategy <|.. SpoiledForkStrategy
    ForkStrategy <|.. NaiveForkStrategy
    ForkStrategy <|.. PairForkStrategy
    ForkStrategy <|.. TokenForkStrategy
    ForkStrategyConfig ..> ForkStrategy : choisit selon philosopher.mode
```

*Figure 2. Une interface, quatre implémentations. `PairForkStrategy` sert deux modes (UNSAFE et LOCKED) car la différence est du côté du superviseur.*

L'interface tient en trois méthodes. `ForkStrategyConfig` choisit l'implémentation avec un `switch` sur `philosopher.mode`. La boucle ne sait pas quel mode elle exécute : on ajoute un mode sans toucher à la boucle. Le choix du transport (HTTP ou Kafka) suit la même idée avec `@ConditionalOnProperty` sur `philosopher.transport` : deux familles de clients, une seule interface vue par le reste du code.

Deux détails de la boucle comptent pour la suite. D'abord `DONE` est envoyé **avant** de rendre les fourchettes, sinon un voisin pourrait commencer à manger avant que le moniteur sache que l'on a fini, et le vérificateur signalerait une fausse violation. Ensuite chaque événement porte un `requestId` unique : le moniteur ignore un événement reçu deux fois.

# 3. Partie 1 : philosophes gâtés et horloges de Lamport

## 3.1 Les philosophes gâtés

En mode SPOILED, aucune ressource n'est partagée : `SpoiledForkStrategy` ne fait rien, chacun mange quand il veut. Le moniteur détecte quand même que deux voisins mangent en même temps avec la « même » fourchette. Comme aucune fourchette n'est réellement partagée, le dashboard affiche ces chevauchements en gris comme **attendus**, alors qu'ils s'affichent en rouge dans tous les autres modes. C'est le problème que les parties suivantes résolvent : sans coordination, le chevauchement est la norme.

## 3.2 L'horloge de Lamport

Les machines n'ont pas d'horloge commune fiable. Pour reconstruire un historique, on utilise une horloge logique, avec deux règles seulement (classe `LamportClock`, 41 lignes) :

- événement local ou envoi : `horloge = horloge + 1` ;
- réception d'un message portant la valeur `m` : `horloge = max(horloge, m) + 1`.

Les méthodes sont `synchronized` : le thread de la boucle et les contrôleurs HTTP partagent la même horloge. Chaque événement envoyé au moniteur porte sa valeur, et le moniteur répond avec la sienne, que le philosophe fusionne.

## 3.3 Ordre partiel sans communication entre philosophes

En mode SPOILED, les philosophes ne communiquent jamais entre eux. Que peut-on dire de l'ordre de leurs événements ? La relation « s'est produit avant » (Lamport) est un **ordre partiel** :

- deux événements du même philosophe sont ordonnés (celui d'avant a une valeur plus petite) ;
- un envoi précède sa réception ;
- deux événements de philosophes différents, sans chaîne de messages entre eux, sont **concurrents** : aucun ne précède l'autre.

Les valeurs de Lamport vérifient « si A précède B alors L(A) < L(B) », mais **pas la réciproque** : L(A) < L(B) n'implique pas que A précède B. Pour deux événements concurrents, l'ordre des nombres est arbitraire. Le moniteur trie par `(lamport, philosopherId)` : cela fabrique un ordre total compatible avec l'ordre partiel, et le numéro du philosophe départage les égalités de façon déterministe.

Ce point explique la partie 1 : deux `EATING` de voisins qui se chevauchent sont concurrents, rien ne les ordonne. Le moniteur ne peut pas dire « A avant B », il constate seulement qu'ils sont simultanés pour la fourchette commune. Dans les parties suivantes, on ajoute des messages (superviseur, jetons) qui créent des chaînes de causalité entre philosophes : le chevauchement devient impossible, et l'ordre de Lamport devient significatif.

# 4. Partie 2 : le superviseur naïf et ses failles

## 4.1 Le superviseur naïf

En mode NAIVE, le philosophe prend ses fourchettes une par une : `GET /forks/{id}` pour demander « est-elle libre ? », puis `POST /forks/{id}/take` pour la prendre. Le superviseur ne fait aucun contrôle global : `take` donne la fourchette même si elle est prise, `release` accepte n'importe qui. C'est exactement ce que demande le sujet, et c'est ce qui rend les failles visibles.

Les failles sont démontrées par des tests dont le nom commence par `demonstrates` (`SupervisorModesTest`). Ils utilisent les vraies stratégies du philosophe et le vrai `ForkService`, appelés en mémoire, avec `ExecutorService` et `CountDownLatch`. Chaque test a un `@Timeout(30)` : un interblocage ne peut pas bloquer la suite.

## 4.2 Faille 1 : la condition de course « vérifier puis prendre »

P0 (F0, F1) et P1 (F1, F2) veulent F1 en même temps. Les deux demandent « F1 est-elle libre ? », les deux reçoivent « oui », puis les deux la prennent. Pour rendre la course **certaine** et non probable, le test (`demonstratesNaiveDoubleAssignment`) place une `CyclicBarrier` : le faux client attend que P0 et P1 aient tous deux vérifié F1 avant de répondre. L'ordre « vérifier, vérifier, prendre, prendre » est ainsi forcé.

Résultat : les deux `acquire()` réussissent, P0 et P1 mangent avec F1 en même temps. Le superviseur écrit `Double attribution : F1 appartient à P0 et est donnée à P1 (aucun contrôle en mode naive)`. C'est une condition de course de type *check-then-act* : le test et l'action sont deux requêtes distinctes, donc non atomiques.

## 4.3 Faille 2 : l'interblocage

Les cinq philosophes ont faim ensemble. Chacun prend sa première fourchette Fi, puis attend F(i+1), que son voisin tient déjà. Personne ne lâche rien.

```mermaid
flowchart LR
    P0["P0<br/>tient F0"] -- attend --> P1["P1<br/>tient F1"]
    P1 -- attend --> P2["P2<br/>tient F2"]
    P2 -- attend --> P3["P3<br/>tient F3"]
    P3 -- attend --> P4["P4<br/>tient F4"]
    P4 -- "attend F0" --> P0
```

*Figure 3. L'attente circulaire du mode naive : chacun tient une fourchette et attend celle du voisin.*

Le test `demonstratesNaiveDeadlock` démarre les cinq ensemble (`CountDownLatch`) avec 300 ms entre les deux fourchettes. Après 1,5 s, aucun `acquire()` n'est terminé, et le superviseur montre que Pi tient Fi pour tout i. En conditions réelles (`./scripts/run-local.sh naive`, qui impose 1,5 s entre les deux fourchettes), l'interblocage apparaît environ 20 s après le lancement. Le dashboard affiche un bandeau rouge, et `GET /forks` répond `{"mode":"naive","owners":[0,1,2,3,4],"servedOrder":[]}`.

## 4.4 Faille 3 : libération par un non-propriétaire

Suite de la faille 1 : le superviseur n'a retenu que le dernier preneur de F1, par exemple P1. P0 croit aussi tenir F1, finit de manger et la rend. Le superviseur accepte sans vérifier : F1 redevient libre alors que P1 mange encore avec elle, et un troisième pourrait la prendre. Le test `demonstratesNaiveReleaseByNonOwner` vérifie que `ownerOf(1) == -1` après cette libération.

## 4.5 Les quatre conditions de Coffman

Un interblocage exige quatre conditions simultanées. Le mode naive les réunit toutes :

| Condition de Coffman | Dans le mode naive |
|------------------------------|----------------------------------------------------------------------|
| Exclusion mutuelle | une fourchette n'est utilisable que par un philosophe à la fois |
| Attente en tenant une ressource | on tient Fi en attendant F(i+1) |
| Pas de réquisition | personne ne peut retirer sa fourchette à un autre |
| Attente circulaire | P0 attend P1, qui attend P2, ..., qui attend P0 |

Il suffit de casser **une** condition pour supprimer l'interblocage. C'est ce que font les deux corrections du projet, de façon différente :

- le mode LOCKED casse « attente en tenant une ressource » : on prend les deux fourchettes ensemble ou aucune ;
- le mode TOKEN casse « pas de réquisition » : un philosophe affamé rend un jeton à une demande plus ancienne.

# 5. Parties 3.1 et 3.2 : section critique, verrou, causalité

## 5.1 Prendre les deux fourchettes d'un coup, sans verrou (3.1)

On suppose maintenant que le philosophe demande les deux fourchettes ensemble : `POST /forks/take-pair`. Cela supprime l'interblocage (plus d'attente en tenant une ressource), mais le serveur web traite les requêtes avec plusieurs threads. Si « vérifier les deux puis réserver les deux » n'est pas atomique, la course est simplement déplacée côté serveur.

Le mode UNSAFE vérifie, attend `supervisor.unsafe-delay-ms` (200 ms) entre la vérification et la réservation pour rendre la course reproductible, puis réserve. Pendant ces 200 ms, un voisin vérifie aussi, trouve la fourchette commune libre, et les deux réservent.

Mesures :

- test `demonstratesUnsafeDoubleAssignmentUnderSimultaneousRequests` : les deux philosophes obtiennent leur paire ;
- au niveau du seul superviseur (`ForkServiceTest`) : 2 réservations accordées sur 2 pour la même fourchette ;
- en conditions réelles (`run-local.sh unsafe`, 50 repas) : 2 doubles attributions lors d'une exécution, 4 lors d'une autre, affichées en rouge par le dashboard.

## 5.2 Le verrou (3.2)

Le mode LOCKED enveloppe « vérifier les deux, réserver les deux » dans un `ReentrantLock`. Un seul thread à la fois exécute cette section critique, l'opération devient atomique. `release` vérifie en plus que le philosophe est bien propriétaire. Le code est écrit pour que le verrou englobe tout le traitement d'une requête, y compris la mise à jour de l'horloge de Lamport :

```java
private ForkReply handle(ForkRequest request, LongPredicate operation) {
    boolean useLock = mode == Mode.LOCKED;
    if (useLock) lock.lock();
    try {
        long now = clock.receive(request.lamport());
        boolean success = operation.test(now);
        return new ForkReply(success, clock.get());
    } finally {
        if (useLock) lock.unlock();
    }
}
```

| Faille | Test de la faille (naive ou unsafe) | Test de la correction (locked) |
|--------------------|----------------------------------------|----------------------------------------|
| Double attribution | `demonstratesNaiveDoubleAssignment` | `lockedPreventsDoubleAssignment` |
| Interblocage | `demonstratesNaiveDeadlock` | `lockedPreventsDeadlock` : les 5 mangent |
| Libération par un non-propriétaire | `demonstratesNaiveReleaseByNonOwner` | `lockedRefusesReleaseByNonOwner` |
| Course côté serveur sous requêtes simultanées | `demonstratesUnsafeDouble...` | `lockedTakePair...` |

*Tableau 1. Chaque faille a un test qui la prouve et un test qui prouve la correction.*

En conditions réelles (`run-local.sh locked`, 50 repas) : « Aucune violation », 10 repas pour chacun, et à la fin le superviseur écrit l'ordre de service (par exemple `[4, 1, 3, 2, 0, 4, 1, 3, 0, 2, ...]`).

## 5.3 Ce que le verrou ne garantit pas : l'équité

Le verrou garantit la **sûreté** (jamais deux voisins avec la même fourchette) et l'absence d'interblocage. Il ne garantit pas l'**équité**. Le superviseur n'a pas de file d'attente : celui qui redemande au bon moment gagne, et deux voisins peuvent se relayer en laissant le philosophe du milieu sur la touche. Le test `measuresResidualStarvationWithLocked` fait manger 5 philosophes pendant 3 s (réflexion 0 à 2 ms, repas 5 à 10 ms) et compte :

| Exécution | Repas de P0 à P4 | Écart max moins min |
|------------|----------------------------------------------------------|------------------------------|
| 1 | 129, 129, 128, 136, 115 | 21 (15 %) |
| 2 | 134, 118, 134, 128, 123 | 16 (12 %) |
| 3 | 133, 125, 134, 119, 130 | 15 (11 %) |
| 4 | 121, 130, 119, 116, 133 | 17 (13 %) |
| 5 | 133, 124, 133, 125, 129 | 9 (7 %) |

*Tableau 2. Famine résiduelle en mode LOCKED : personne n'est bloqué pour toujours, mais l'écart atteint 7 à 15 %.*

La famine n'est pas l'interblocage : dans l'interblocage plus personne n'avance, dans la famine certains avancent moins que d'autres. Le mode TOKEN (section 6) traite ce point.

## 5.4 Lamport causal via le superviseur

Pour que le moniteur trie correctement par `(lamport, philosopherId)`, il faut que « A rend la fourchette » ait un numéro plus petit que « B prend la fourchette ». Les deux philosophes ne se parlent pas : la causalité passe par le superviseur.

```mermaid
sequenceDiagram
    participant A as Philosophe A
    participant S as Superviseur
    participant B as Philosophe B
    Note over A: DONE (lamport 101)
    A->>S: release-pair (lamport 102)
    Note over S: horloge = max(s, 102) + 1
    S-->>A: réponse (horloge du superviseur)
    B->>S: take-pair
    Note over S: horloge = max(s, reçue) + 1
    S-->>B: réponse (horloge du superviseur lue APRÈS l'opération)
    Note over B: horloge = max(b, réponse) + 1<br/>EATING de B est donc > DONE de A
```

*Figure 4. La chaîne de causalité : DONE de A, release, horloge du superviseur, réponse à B, EATING de B.*

Le superviseur fait `max + 1` à chaque requête, puis répond avec son horloge **lue après l'opération**. Le philosophe fusionne cette réponse (`max + 1`). Il en résulte la chaîne DONE de A < release de A < horloge du superviseur ≤ réponse à B < EATING de B.

**Contre-épreuve chiffrée** (`LamportCausalityTest`). Un test qui passe ne prouve rien tant qu'on n'a pas vu qu'il peut échouer. Les tests :

- `releaseByAPrecedesTakeByBInLockedMode` et `...InNaiveMode` : A part avec une horloge à 100, B à 0 ; le `EATING` de B doit dépasser le `DONE` de A ;
- `twoHundredMealsShowNoOverlapInLamportOrder` : 200 repas en LOCKED, avec un moniteur qui ne renvoie pas d'horloge (seul le superviseur relie les horloges). Les événements sont rejoués dans l'ordre de Lamport à travers le vrai `ForkConflictVerifier` : **0 chevauchement**.

Contre-épreuve : en désactivant la fusion de l'horloge du superviseur côté philosophe, les deux premiers tests échouent (« EATING de B (2) doit suivre DONE de A (102) ») et le troisième trouve **48 à 59 faux chevauchements** sur 200 repas. Avec la fusion : 0. Les tests mesurent donc bien la causalité, ils ne sont pas passants par hasard.

# 6. Partie 3.3 : le protocole à jetons

## 6.1 Le problème

Plus de superviseur. Les philosophes sont des microservices qui s'échangent des messages HTTP, chacun gère un jeton (le droit d'utiliser une fourchette), et le protocole doit garantir l'exclusion mutuelle, l'absence d'interblocage et l'équité. Le sujet précise que chaque philosophe peut demander deux fourchettes quelconques, d'où la diffusion de la demande à tous.

## 6.2 Le protocole en trois idées

1. **Un jeton par fourchette.** Avoir le jeton de Fi, c'est avoir le droit de l'utiliser. Au départ Pi détient le jeton de Fi.
2. **Le ticket de Lamport donne la priorité.** Quand Pi a faim, il prend un ticket `ts` (la valeur de son horloge) et diffuse `(ts, Pi, fourchettes)` à tous. Chacun range les demandes dans une file triée par `(ts, philosopherId)` : le plus petit ticket passe en premier. C'est un ordre **total**, donc tout le monde classe les demandes de la même façon.
3. **Une règle unique**, appliquée après chaque message reçu :

> Un jeton qui ne sert pas à un repas en cours va à la demande la plus prioritaire qui en a besoin (y compris la mienne).

Conséquences : un philosophe qui mange ne cède rien ; un philosophe affamé cède à une demande plus ancienne que la sienne ; un philosophe qui réfléchit donne ses jetons à qui les demande. Une demande **garde son ticket** jusqu'au repas. En fin de repas, on diffuse un `release` puis on réapplique la règle.

Trois messages : `request` (`requestId, from, ts, forks`), `token` (`forkId, seq, from, to`) et `release` (`requestId, from`). Chaque message reçu fusionne l'horloge de Lamport.

## 6.3 La règle dans le code

Toute la règle tient en une méthode de `TokenNode.applyRule`, appelée après chaque message :

```java
private void applyRule() {
    for (int fork : List.copyOf(tokens.keySet())) {
        if (state == State.EATING && myRequest.forks().contains(fork)) {
            continue;   // jeton utilisé par mon repas en cours : je ne cède jamais
        }
        RequestMessage winner = mostPriorityRequestFor(fork);
        if (winner == null || winner.from() == id) {
            continue;   // personne n'en veut, ou c'est moi le plus prioritaire
        }
        giveToken(fork, winner);
    }
    if (state == State.HUNGRY && tokens.keySet().containsAll(myRequest.forks())) {
        state = State.EATING;
        canEat.countDown();   // réveille le thread bloqué dans acquire()
    }
}
```

Un seul thread modifie l'état. Les contrôleurs HTTP et le thread du philosophe déposent leurs messages dans une `BlockingQueue` ; un thread (`token-node-i`) les traite un par un. Il n'y a ni verrou ni course possible sur l'état. Les envois partent par une file et un thread **par voisin** (`HttpOutbox`) : le thread du protocole n'attend jamais le réseau, et les messages vers un même voisin partent dans l'ordre.

## 6.4 Exemple pas à pas : N = 3

C'est la situation d'interblocage du mode naive. P0 veut F0 et F1, P1 veut F1 et F2, P2 veut F2 et F0, et chacun tient déjà le jeton de sa première fourchette. Les trois horloges valent 0, donc les trois tickets valent 1. Priorité : (1, P0) < (1, P1) < (1, P2).

| Étape | Ce qui se passe | Jetons P0 | Jetons P1 | Jetons P2 |
|-------|--------------------------------------------------|---------------|--------------|--------------|
| 0 | départ | F0 | F1 | F2 |
| 1 | les trois ont faim, diffusent (1, P0), (1, P1), (1, P2) | F0 | F1 | F2 |
| 2 | P1 reçoit (1, P0) qui veut F1 : (1, P0) passe avant (1, P1), **P1 cède F1** | F0 | | F2 |
| 3 | P2 reçoit (1, P1) qui veut F2 : P1 est plus prioritaire, **P2 cède F2** à P1 | F0 | | |
| 4 | P0 reçoit (1, P2) qui veut F0 : P0 est plus prioritaire, il garde F0 | F0 | F2 | |
| 5 | P0 reçoit F1 | **F0, F1 : mange** | F2 | |
| 6 | P0 a fini, release : F1 va à P1, F0 va à P2 | | **F1, F2 : mange** | F0 |
| 7 | P1 a fini, release : F2 va à P2 | | F1 | **F0, F2 : mange** |

*Tableau 3. Les trois philosophes mangent dans l'ordre des tickets. Le cercle d'attente est cassé à l'étape 2.*

Le test `TokenProtocolTest` rejoue ce scénario ligne par ligne.

Le diagramme de séquence suivant montre une demande, une cession et un release, pour N = 3 : P0 (ticket 5) et P1 (ticket 7) ont faim presque en même temps.

```mermaid
sequenceDiagram
    participant P0
    participant P1
    participant P2
    Note over P0: a faim, ticket ts=5<br/>détient F0
    Note over P1: a faim, ticket ts=7<br/>détient F1, attend F2
    Note over P2: réfléchit, détient F2
    P0->>P1: request(from=0, ts=5, F0 et F1)
    P0->>P2: request(from=0, ts=5, F0 et F1)
    P1->>P0: request(from=1, ts=7, F1 et F2)
    P1->>P2: request(from=1, ts=7, F1 et F2)
    P2->>P1: token(F2, seq=3)
    Note over P1: file : (5, P0) puis (7, P1)<br/>F1 va à (5, P0) : P1 cède
    P1->>P0: token(F1, seq=4)
    Note over P0: détient F0 et F1 : mange
    Note over P0: fin du repas
    P0->>P1: release
    P0->>P2: release
    P0->>P1: token(F1, seq=5)
    Note over P1: détient F1 et F2 : mange
```

*Figure 5. Une cession en pratique : P1 avait faim et tenait F1, mais le ticket de P0 est plus ancien.*

## 6.5 Preuve informelle

Il s'agit d'arguments de raisonnement, pas d'une vérification formelle (voir la section 10).

**Exclusion mutuelle.** Il existe exactement un jeton par fourchette, créé une fois au départ chez Pi. Un transfert le retire de l'expéditeur **avant** l'envoi, et le receveur ne l'ajoute que si `seq` est plus grand que le dernier vu : un message dupliqué ne crée pas de deuxième jeton. Un philosophe ne passe `EATING` que s'il détient les jetons de toutes ses fourchettes, et pendant un repas la règle saute ces jetons. Deux voisins qui partagent une fourchette ne peuvent donc pas manger en même temps : il faudrait deux jetons pour cette fourchette.

**Absence d'interblocage.** On casse la condition « pas de réquisition » : un jeton tenu par un philosophe affamé lui est retiré dès qu'une demande plus ancienne le réclame. Dans un cercle d'attente, prenons la demande R la plus ancienne du cercle. Chaque jeton dont R a besoin est soit chez un philosophe qui mange (il finit en temps fini, et la règle donne alors le jeton à R ou à plus ancien), soit chez un philosophe affamé dont la demande est plus récente que R : il cède dès qu'il connaît R, et il la connaît car R est diffusée à tous. R finit donc par réunir ses jetons, et le cercle se défait. Plus généralement, la demande la plus ancienne de toute la table finit toujours par manger.

**Absence de famine.** Une demande garde son ticket `t` jusqu'au repas. Dès qu'un philosophe a reçu cette demande, son horloge dépasse `t` (fusion de Lamport) : toutes ses demandes suivantes auront un ticket plus grand et passeront après. Seules les demandes déjà parties avant que la nôtre ne soit connue peuvent passer devant, c'est-à-dire au plus une par philosophe, et chacune est servie en temps fini. L'attente est bornée : c'est une file équitable ordonnée par tickets.

## 6.6 Fiabilité du protocole

Un retry HTTP peut renvoyer un message qui était en fait déjà arrivé (la réponse s'est perdue, pas la requête). Deux protections :

- `requestId` unique : une demande reçue deux fois, ou arrivant après son `release`, est ignorée ;
- `seq` incrémenté à chaque transfert : un jeton reçu avec `seq` inférieur ou égal au dernier vu est un doublon ignoré. Sans cela, un retry pourrait créer un deuxième jeton, donc casser l'exclusion mutuelle.

Les appels sont protégés par Resilience4j (section 8).

## 6.7 Trace réelle commentée

Déploiement réel de 5 JVM, réflexion 0 ms, repas 0 à 5 ms : **1 509 repas en 26 s, aucune violation**. Extrait des logs de P1 et P0, qui montre deux demandes qui se croisent sur le réseau :

```
P1  18:21:53.384 P1 a fini de manger : release diffusé
P1  18:21:53.387 P1 demande F1 et F2 avec le ticket ts=16138
P0  18:21:53.386 P0 demande F0 et F1 avec le ticket ts=16136
P1  18:21:53.387 P1 reçoit la demande de P0 pour F0 et F1 (ts=16136)
P1  18:21:53.387 P1 cède le jeton F1 à P0 : (ts=16136, P0) passe avant
                 ma demande (ts=16138, P1)
P0  18:21:53.389 P0 reçoit le jeton F1 de P1 (seq=569)
P0  18:21:53.393 P0 détient les jetons de F0 et F1 : il mange
```

Les deux demandes partent à 1 ms d'écart, avant que chacun ait reçu celle de l'autre : c'est la situation qui bloquerait tout sans la règle. P1, bien qu'affamé, cède F1 parce que 16136 est inférieur à 16138. Sur les 1 509 repas, il n'y a eu que 2 cessions de ce type : en régime établi, un philosophe qui redemande a déjà reçu les demandes en attente, et la règle se contente de passer les jetons de celui qui a fini à celui qui attend. Mais ce cas rare est précisément celui qui bloquerait la table.

# 7. Comparaison LOCKED et TOKEN

## 7.1 Équité contre débit

Mêmes réglages que la mesure de la section 5.3 (5 philosophes, réflexion 0 à 2 ms, repas 5 à 10 ms, 3 s sans fin). Cinq exécutions du test `tokenIsFairerThanLocked` :

| Exécution | TOKEN : repas de P0 à P4 | Écart TOKEN | LOCKED : repas de P0 à P4 | Écart LOCKED |
|----------|----------------------------|------------|--------------------------------------|------------|
| 1 | 60, 60, 60, 60, 60 | 0 % | 126, 135, 127, 129, 131 | 7 % |
| 2 | 60, 59, 59, 59, 59 | 2 % | 114, 135, 127, 131, 135 | 16 % |
| 3 | 60, 60, 60, 59, 59 | 2 % | 128, 126, 135, 131, 126 | 7 % |
| 4 | 60, 60, 60, 60, 59 | 2 % | 119, 133, 124, 121, 138 | 14 % |
| 5 | 59, 59, 59, 59, 58 | 2 % | 110, 129, 119, 118, 137 | 20 % |

*Tableau 4. TOKEN est quasi parfaitement équitable, LOCKED sert environ deux fois plus de repas.*

| | LOCKED | TOKEN |
|----------------------|---------------------------------------|---------------------------------------|
| Repas par philosophe en 3 s | environ 110 à 138 | environ 58 à 60 |
| Écart entre philosophes | 7 à 20 % | 0 à 2 % (au plus un repas) |
| Point central | oui, le superviseur et son verrou | non |
| Messages par repas | une requête et une réponse pour `take-pair`, autant pour `release-pair`, plus les nouvelles tentatives si refusé | 4 demandes + 4 releases + environ 2 jetons, soit 10 pour N = 5 |
| Équité | non garantie | par construction (file triée par ticket) |

*Tableau 5. Équité contre débit.*

Dans `./mvnw verify`, avec une JVM déjà chaude, TOKEN monte à environ 118 repas par philosophe (écart de 1 %) et LOCKED reste vers 130 : l'écart de débit dépend de la chaleur de la JVM, mais le sens de la comparaison ne change pas.

## 7.2 L'effet de convoi

Pourquoi TOKEN sert-il moins de repas ? Pour respecter l'ordre des tickets, un philosophe prioritaire **garde un jeton qu'il ne peut pas encore utiliser**, et son voisin moins prioritaire attend alors que sa fourchette est libre. C'est l'effet de convoi : une file ordonnée rend les progrès dépendants les uns des autres. LOCKED, lui, sert n'importe qui dont les deux fourchettes sont libres, d'où un meilleur débit et une moins bonne équité.

L'expérience de résilience en donne une version extrême. Pendant la pause de 20 s de P2, **un seul repas** a été servi sur toute la table : le jeton F2 était en route vers P2, donc P1 attend F2 en gardant F1, P0 attend alors F1, et ainsi de suite autour de la table. L'ordre strict a ce prix.

## 7.3 Nombre de messages par repas

Mesures sur la démo réelle de 50 repas :

- **200 messages de demande** reçus, soit 4 par repas (la diffusion aux N moins 1 autres) ;
- **94 transferts de jeton**, soit environ 2 par repas (confirmé sur 1 509 repas : environ 3 100 transferts).

Chaque repas coûte donc (N moins 1) demandes, (N moins 1) releases et environ 2 jetons : 10 messages pour N = 5, et la charge totale par tour de table croît comme N². Un fait intéressant : en affectation NEIGHBOR (Fi et F(i+1)), **seuls les voisins échangent réellement des jetons**. Aucun jeton n'a circulé entre non-voisins. La diffusion à tous sert à deux choses : l'ordre global des tickets (chacun fusionne les horloges de tout le monde, d'où l'équité), et l'affectation ROTATING où le voisin change à chaque repas.

# 8. Résilience avec Resilience4j

Un microservice doit survivre à la panne d'un autre. Trois mécanismes de Resilience4j, posés par annotations sur les clients (`SupervisorClient`, `PeerClient`) :

- **`@Retry`** : réessaie un appel raté, avec une attente qui double (backoff exponentiel) ;
- **`@CircuitBreaker`** : si trop d'appels échouent, le circuit s'ouvre et les appels suivants échouent tout de suite, sans attendre le délai réseau, puis le circuit se referme quand le service répond de nouveau ;
- **fallback** : le plan B quand tout a échoué.

| | Appels au superviseur | Appels entre philosophes (TOKEN) |
|--------------|-------------------------------------------|-------------------------------------------|
| Retry | 3 essais, attente 500 ms puis 1 s | 3 essais, attente 200 ms puis 400 ms |
| Circuit | un circuit `supervisor` : ouvert si au moins 50 % d'échecs sur les 6 derniers appels (minimum 3), ouvert 10 s, puis demi-ouvert avec 2 appels de test | un circuit **par voisin** (`peer-0`, `peer-1`, ...), mêmes seuils, ouvert 5 s |
| Fallback | le philosophe patiente 2 s, puis la stratégie réessaie | renvoie `false` : `HttpOutbox` remet le message en tête de la file de ce voisin |
| Délais réseau | connexion 2 s, lecture 3 s | idem |

Le circuit par voisin est important : un voisin arrêté n'ouvre que son propre circuit, les échanges avec les autres continuent. Il est obtenu en nommant le circuit par une expression (`#circuit`, un paramètre de la méthode d'envoi).

## 8.1 Expérience 1 : arrêt du superviseur pendant 30 s

Scénario : `./scripts/run-local.sh locked --philosopher.meals=0` puis `./scripts/resilience-demo.sh 30`. Extrait du log de P0 :

```
16:50:06 WARN Retry supervisor : essai 1 échoué (failed to respond)
16:50:07 WARN Retry supervisor : essai 2 échoué (Connection refused)
16:50:08 WARN Circuit breaker supervisor : State transition from CLOSED to OPEN
16:50:08 WARN P0 : superviseur indisponible, nouvel essai dans 2000 ms
16:50:18 WARN Circuit breaker supervisor : State transition from OPEN to HALF_OPEN
16:50:18 WARN Circuit breaker supervisor : State transition from HALF_OPEN to OPEN
16:50:36                              redémarrage du superviseur
16:50:44 WARN Circuit breaker supervisor : State transition from HALF_OPEN to CLOSED
16:50:45 INFO P0 mange (repas 3), fourchettes F0 et F1
```

Ce que l'on observe :

1. le retry : chaque appel est essayé trois fois, les attentes se lisent dans les horodatages ;
2. le circuit s'ouvre après 3 échecs, ensuite les appels échouent immédiatement (`CallNotPermittedException`) ;
3. le fallback : les philosophes ne plantent pas, ils patientent 2 s puis réessaient, et restent « a faim » sur le dashboard ;
4. environ 12 s après l'arrêt, l'erreur change : « superviseur introuvable dans Eureka », l'instance a été retirée de l'annuaire ;
5. reprise : P0 mange de nouveau **9 s** après le redémarrage, et 30 repas ont suivi dans les 30 s. Au premier essai la reprise prenait **26 s** à cause du cache de réponses du serveur Eureka (30 s par défaut) ; il est réglé à 3 s (`response-cache-update-interval-ms`).

Un test automatique (`SupervisorResilienceTest`, `RestTemplate` simulé) vérifie : 3 appels puis fallback, circuit OPEN, aucun appel réseau tant qu'il est ouvert, puis HALF_OPEN et CLOSED quand le superviseur répond de nouveau.

## 8.2 Expérience 2 : un philosophe suspendu en mode TOKEN

`./scripts/token-pause-demo.sh 20` suspend P2 pendant 20 s (`SIGSTOP`) puis le relance (`SIGCONT`). Le processus garde son état en mémoire. Log de son voisin P1 :

```
18:19:19 WARN Retry peer : essai 1 échoué (Read timed out), retry dans 200 ms
18:19:22 WARN Retry peer : essai 2 échoué (Read timed out), retry dans 400 ms
18:19:26 WARN Circuit breaker peer-2 : State transition from CLOSED to OPEN
18:19:26 WARN P2 injoignable : ReleaseMessage remis en file
18:19:31 WARN Circuit breaker peer-2 : State transition from OPEN to HALF_OPEN
18:19:36 WARN Circuit breaker peer-2 : State transition from HALF_OPEN to OPEN
                                                   18:19:36 : P2 relancé
18:19:42 WARN Circuit breaker peer-2 : State transition from HALF_OPEN to CLOSED
18:19:42 INFO P1 reçoit le jeton F2 de P2 (seq=41)
```

Seul le circuit `peer-2` s'ouvre. Les messages pour P2 ne sont pas perdus : ils attendent en tête de file et partent dès que le circuit se referme, 6 s après la reprise. Résultat : 1 repas servi pendant la pause, **147 repas dans les 30 s après la reprise**, aucune violation. Le test `TokenHttpTest.slowThenStoppedPhilosopherIsRetriedThenEveryoneResumes` rejoue ce scénario : `peer-2` s'ouvre, `peer-0` et `peer-3` restent fermés, puis 75 repas sur 75, 0 violation.

Une anecdote utile : pendant une première exécution, le Mac s'est mis en veille profonde. Au réveil, Eureka avait expiré les inscriptions (« P2 introuvable dans Eureka »), les envois ont échoué, ont été remis en file, puis sont partis dès la réinscription. Le protocole a repris seul, sans violation.

# 9. Kafka et Docker

## 9.1 Deux transports pour les mêmes échanges

Par défaut les services s'appellent en HTTP. Avec `philosopher.transport=KAFKA` (et `monitor.transport`, `supervisor.transport`), les mêmes échanges passent par Kafka. Le comportement du philosophe, du moniteur et du superviseur ne change pas, seul le tuyau change : le choix se fait par propriété, avec des clients HTTP ou Kafka derrière les mêmes interfaces. Kafka tourne en mode KRaft (sans ZooKeeper), une seule instance, `apache/kafka:3.9.1` (image arm64 officielle).

```mermaid
flowchart LR
    P["philosophes"] -- "philosopher-events<br/>1 partition, clé = id" --> M["moniteur<br/>groupe monitor"]
    P -- "fork-requests<br/>5 partitions, clé = id" --> S["superviseur<br/>groupe supervisor, 5 threads"]
    S -- "fork-replies<br/>clé = id" --> P
```

*Figure 6. Les quatre familles de topics.*

| Échange | Topic | Partitions | Clé | Consommateur (groupe) |
|----------------------|----------------------|--------|----------------|------------------------|
| événements vers le moniteur | `philosopher-events` | 1 | `philosopherId` | moniteur (`monitor`) |
| requêtes au superviseur | `fork-requests` | 5 | `philosopherId` | superviseur (`supervisor`), 5 threads |
| réponses du superviseur | `fork-replies` | 1 | `philosopherId` | chaque philosophe (`philosopher-{id}-replies`) |
| messages TOKEN | `philosopher-{id}-inbox` | 1 | id de l'expéditeur | philosophe `id` (`philosopher-{id}`) |

## 9.2 Choix de réalisation

- **Requête et réponse.** Kafka n'a pas de requête/réponse. L'opération (`take-pair`...) est dans le message (`ForkCommand` avec un `requestId`), le superviseur répond sur `fork-replies` avec le même `requestId`, et chaque philosophe garde dans une table `requestId vers CompletableFuture` la seule réponse qu'il attend.
- **Pas de retry sur les requêtes au superviseur.** Renvoyer la requête serait faux : le superviseur l'exécuterait deux fois, et le second `take-pair` serait refusé pour toujours puisque les fourchettes sont déjà à ce philosophe. Si le superviseur est arrêté, la requête reste dans le topic.
- **Cinq partitions et cinq threads pour `fork-requests`.** Le superviseur HTTP traite des requêtes en parallèle ; un seul thread Kafka cacherait la faille du mode UNSAFE. Les requêtes d'un même philosophe ont la même clé, donc la même partition, donc restent dans l'ordre.
- **Pas de réponse aux événements.** Le philosophe ne fusionne donc pas l'horloge du moniteur. Sans conséquence : l'ordre de Lamport vient du superviseur ou des jetons, dont les messages portent leur horloge.
- **`auto.offset.reset=earliest`** : un groupe qui démarre lit ce qui l'attend. Avec `latest`, un philosophe démarré après son voisin raterait sa première demande.
- **Idempotence côté consommateur.** Kafka garantit « au moins une livraison » : un message peut arriver deux fois (reprise avant la validation de l'offset). `requestId` (moniteur, demandes) et `seq` (jetons) rendent le traitement idempotent.

## 9.3 Partitions, clés et ordre : pourquoi une seule partition pour les événements

Kafka n'ordonne qu'**à l'intérieur d'une partition**. La clé choisit la partition (hachage) : même clé, même partition, ordre conservé pour cette clé. Mais le vérificateur du moniteur compare des événements de clés différentes (le `DONE` de P1 doit précéder le `EATING` de P2).

Expérience : topic créé à la main avec 3 partitions, deux moniteurs dans le même groupe. `monitor-1` a reçu P0, P2 et P3, `monitor-2` P1 et P4. Chaque moniteur ne voit qu'une partie des voisins, dans un ordre qui n'est plus l'ordre réel. Résultat en mode LOCKED, où le superviseur confirme **0 double attribution** : `monitor-1` affichait **14 violations**, toutes fausses. On a donc retenu une seule partition pour `philosopher-events` : c'est la solution la plus simple, et 5 philosophes produisent peu de messages. L'alternative serait un vérificateur qui trie par horloge de Lamport avec une fenêtre d'attente.

## 9.4 Groupes de consommateurs

Un second moniteur lancé sur le réseau de Compose :

| Cas | Observation |
|-------------------------|---------------------------------------------------------------------------|
| Même groupe `monitor`, topic à 1 partition | une partition ne va qu'à un seul consommateur du groupe. Après rééquilibrage, `monitor-2` a pris la partition : `monitor-1` est resté figé à **151** repas, `monitor-2` est passé de 10 à 69 puis a continué. Le parallélisme maximal est le nombre de partitions |
| Deux groupes différents (`monitor` et `monitor-b`) | chaque groupe a son propre offset et reçoit **tous** les événements. `monitor-b`, créé en retard, a relu tout l'historique (1 155 événements), dashboard à **388** repas contre 69 pour `monitor-2` |

*Tableau 6. Dans un groupe, les partitions sont partagées ; entre groupes, tout est diffusé (publication-abonnement).*

C'est aussi pourquoi chaque philosophe a son propre groupe pour `fork-replies` (sinon une réponse irait au hasard à l'un des cinq), alors que le superviseur a un groupe unique (une requête ne doit être traitée qu'une fois).

## 9.5 Persistance : arrêt du moniteur

Avec `MODE=token TRANSPORT=kafka MEALS=0`, on arrête le moniteur pendant que les philosophes mangent :

| Moment | Offset validé du groupe `monitor` | Fin du topic | Retard (lag) |
|----------------------------|----------------------------|----------------------|----------------------|
| à l'arrêt | 506 | 529 | 23 |
| 40 s après l'arrêt | 506 | 662 | **156** |
| 12 s après le redémarrage | 716 | 716 | **0** |

*Tableau 7. Les philosophes continuent, les événements s'accumulent dans Kafka, le moniteur les rattrape.*

Les philosophes ont continué à manger (la fin du topic avance de 529 à 662). Au redémarrage, le moniteur a repris à l'offset 506 et lu les 210 événements manquants en quelques secondes ; la plage relue contenait 71 `EATING` et 70 `DONE`. En HTTP, le même arrêt donne « événement perdu » et un dashboard incomplet pour toujours. Réserve importante : le moniteur garde ses données dans **H2 en mémoire**, il a donc oublié les 506 premiers événements. Kafka ne perd rien, mais l'affichage ne repart que de l'offset validé.

## 9.6 Un philosophe en pause en TOKEN, comparaison HTTP et Kafka

Avec `docker pause` sur P2 pendant 23 s : 6 messages se sont accumulés dans `philosopher-2-inbox`, lus dans l'ordre à la reprise, et 10 repas ont été servis dans les 6 s suivantes. Les logs des voisins ne contiennent aucun retry ni circuit ouvert : Kafka absorbe la panne.

| Critère | HTTP (RestTemplate) | Kafka |
|--------------|-------------------------------------------|-------------------------------------------|
| Latence | appel direct : 200 repas TOKEN en **2,8 s** (`TokenHttpTest`) | détour par le broker : mêmes 200 repas en **6,6 s** (`TokenKafkaTest`, Kafka embarqué, démarrage des consommateurs compris), LOCKED en 6,8 s |
| Couplage | l'émetteur connaît l'adresse du destinataire (Eureka) et l'attend vivant | l'émetteur ne connaît que le nom d'un topic, plus d'ordre de démarrage |
| Panne du destinataire | retry, circuit breaker, file en mémoire | rien à faire côté émetteur |
| Persistance | aucune, message en vol perdu si l'émetteur s'arrête | topic sur disque, relu par offset |
| Ordre | par voisin (une file par voisin) | par partition |
| Doublons | possibles (retry) | possibles (au moins une livraison) : `requestId` et `seq` |
| Complexité | faible | un broker, des topics, des groupes, 300 à 500 Mo de mémoire en plus |

*Tableau 8. Pour ce problème HTTP suffit, et il est plus rapide parce que tout est local.*

Kafka apporte surtout la reprise après panne du moniteur et un couplage plus faible. Il **ne règle pas** la perte d'état d'un philosophe : Kafka garde les messages, pas l'état du `TokenNode`. `docker pause` conserve l'état ; `docker stop` suivi de `docker start` le remet à zéro (section 11).

## 9.7 Docker et Docker Compose

Chaque service a un Dockerfile **multi-stage** : `eclipse-temurin:21-jdk` compile avec `./mvnw -pl <module> -am`, puis `eclipse-temurin:21-jre` ne garde que le jar. L'image finale n'a ni Maven, ni sources, ni JDK. Le conteneur tourne avec un utilisateur non administrateur, et `exec java` fait recevoir `SIGTERM` à la JVM pour un arrêt propre. Premier build des 4 images : 2 min 38 s.

Le `docker-compose.yml` démarre Kafka, Eureka, le moniteur, le superviseur et 5 philosophes. Le mode et le transport se choisissent par variables d'environnement :

```bash
MODE=token TRANSPORT=kafka docker compose up --build
docker compose down -v      # arrête tout et supprime les données de Kafka
```

Trois notions de réseau à comprendre :

- **Mapping de ports** `8090:8090` (hôte : conteneur) : sert uniquement au Mac (navigateur, `curl`). On publie 8090, 8761 et 9092 ; les philosophes n'ont pas de mapping.
- **Réseau interne de Compose** : les conteneurs se parlent directement par le **nom du service** (`http://eureka:8761`), résolu par le DNS de Docker. `localhost` dans un conteneur désigne le conteneur lui-même.
- **Deux adresses annoncées par Kafka** : `INTERNAL://kafka:19092` pour les conteneurs, `EXTERNAL://localhost:9092` pour le Mac. Un client doit joindre l'adresse que le broker lui annonce après la première connexion.

`depends_on` avec `condition: service_healthy` et des `healthcheck` fait attendre que les services soient prêts, pas seulement démarrés.

**Mémoire.** Docker Desktop est limité (3,8 Go) pour 8 JVM Spring Boot et Kafka. Chaque JVM tourne avec `-Xmx160m -Xss512k -XX:MaxMetaspaceSize=128m -XX:ReservedCodeCacheSize=40m -XX:+UseSerialGC -XX:TieredStopAtLevel=1`, Kafka avec `-Xmx384m`. Le heap n'est qu'une partie de la consommation (metaspace, piles de threads, tampons), d'où des `mem_limit` plus grands que `-Xmx`.

| Conteneur | `mem_limit` | Mesuré (`docker stats`, régime établi) |
|--------------------------|--------------|------------------------------------------------------------|
| kafka | 640 Mo | 359 Mo (TOKEN), 517 Mo (LOCKED) |
| eureka | 360 Mo | 305 Mo |
| monitor | 400 Mo | 313 Mo |
| supervisor | 320 Mo | 261 à 268 Mo |
| philosopher-0 à 4 | 5 x 320 Mo | 198 à 229 Mo chacun |
| **Total** | **3 320 Mo** | **2 289 à 2 315 Mo (TOKEN, Kafka), 2 531 Mo (LOCKED, Kafka)** |

*Tableau 9. Aucun conteneur n'a été tué (`OOMKilled=false`).*

Un premier essai avec des limites de 300 Mo était trop juste (Eureka à 296 Mo, philosophes à 255 Mo), d'où les limites actuelles.

# 10. Stratégie de test

## 10.1 Ce qui existe

`./mvnw clean verify` exécute **97 tests** dans 21 classes, tous verts (7 dans `common`, 17 dans `monitor-service`, 12 dans `supervisor-service`, 61 dans `philosopher-service`). Dans un clone neuf du dépôt, la commande passe en environ 1 min 7 s. Quatorze classes de test posent un `@Timeout` : un interblocage ne peut jamais bloquer la suite.

| Type | Tests | Classes principales | Ce que cela démontre |
|------------------|-------|--------------------------------|-------------------------------------------|
| Unitaires (JUnit 5, Mockito) | 65 | `LamportClockTest` (7), `TokenNodeTest` (18), `ForkServiceTest` (9), `PhilosopherLoopTest` (9), `KafkaClientsTest` (9), `KafkaMessagesTest` (4), vérificateur, interblocage, listeners | règles isolées : horloge (y compris en concurrence), règle d'attribution des jetons, cession, refus de céder pendant un repas, doublons de `requestId` et `seq`, une commande Kafka par opération, sérialisation JSON |
| Démonstration de failles et de causalité | 11 | `SupervisorModesTest` (8), `LamportCausalityTest` (3) | les failles naive et unsafe existent vraiment, et locked les corrige ; contre-épreuve de la causalité |
| Simulation du protocole | 4 | `TokenProtocolTest` | 5 philosophes affamés, 200 repas, 0 violation, sur un réseau en mémoire qui réordonne les messages ; cas N = 3 ; ROTATING ; équité comparée à LOCKED |
| Intégration (Spring, HTTP réel ou Kafka embarqué) | 17 | `TokenHttpTest`, `TokenKafkaTest`, `LockedKafkaTest`, `EventKafkaIntegrationTest`, `SupervisorResilienceTest`, dashboard, applications | 5 applications complètes, 200 repas sans violation ni interblocage, en TOKEN HTTP, TOKEN Kafka et LOCKED Kafka ; retry et circuit breaker ; événements consommés à la reprise du moniteur |

*Tableau 10. Les 97 tests par type.*

Le vérificateur du moniteur sert aussi de **juge** dans les tests longs : les tests rejouent les événements dans l'ordre de Lamport à travers le vrai `ForkConflictVerifier` et exigent 0 violation. Les tests Kafka utilisent un broker embarqué (`@EmbeddedKafka`) : pas de Docker pour faire tourner la suite.

## 10.2 Ce que ces tests démontrent

- que chaque faille annoncée existe (le test de la faille échoue si on la corrige) et que chaque correction la supprime ;
- que le protocole à jetons tient sur 200 repas, avec des messages réordonnés, en HTTP réel et en Kafka ;
- que les mécanismes de résilience se déclenchent (retry, circuit, fallback) et que le système reprend ;
- que les tests mesurent bien ce qu'ils disent (contre-épreuve de la section 5.4).

## 10.3 Ce qu'ils ne prouvent pas

Un test exécute **certains** entrelacements de threads et de messages ; la propriété « jamais deux voisins avec la même fourchette » porte sur **tous**. 200 repas sans violation rendent une erreur peu probable, mais ne la rendent pas impossible : une course rare peut ne jamais se produire en test. Les preuves informelles de la section 6.5 sont des raisonnements, pas des preuves vérifiées par machine. Pour une preuve, il faudrait une **vérification formelle** : modéliser le protocole (par exemple en TLA+ avec le vérificateur de modèles TLC, ou avec un outil de vérification d'états) et vérifier exhaustivement l'exclusion mutuelle, l'absence d'interblocage et l'absence de famine sur toutes les exécutions d'un petit système. Les tests ne couvrent pas non plus les pannes définitives avec perte d'état (section 11), ni de plus gros systèmes (N = 5 uniquement, un seul broker Kafka).

# 11. Limites et pistes de solution

| Limite | Pourquoi | Piste de solution |
|--------------------|----------------------------------------|----------------------------------------|
| **Jeton perdu si son détenteur s'arrête définitivement** | un jeton n'existe que chez un philosophe. S'il meurt avec lui, ses voisins attendent pour toujours, et comme les demandes plus récentes passent derrière, toute la table peut s'arrêter. Rien ne régénère un jeton | détecter la panne (délai, heartbeat), puis élire le philosophe qui recrée le jeton avec un `seq` plus grand. Ou s'appuyer sur un **outil de coordination comme ZooKeeper** : un verrou distribué sur nœud éphémère est libéré automatiquement quand le détenteur disparaît (c'est l'objet de la partie 3.4, hors périmètre) |
| **Jeton dupliqué si un philosophe redémarre avec un état neuf** | un processus relancé croit détenir Fi (`seq` 0) avec une file vide. Si le jeton de Fi vit ailleurs, il y en a deux : une violation devient possible | **échange au démarrage** : le philosophe relancé interroge ses pairs (qui détient quoi, quel `seq`) avant de prétendre quoi que ce soit. Et **persister l'état** (jetons, `seq`, file) avec Spring Data JPA sur une base qui survit au processus |
| **État du superviseur et du moniteur en mémoire** | le superviseur oublie qui tient quoi après un redémarrage (il a refusé la libération de P0 : « P0 veut rendre F0 qui appartient à personne »). Le moniteur a son H2 en mémoire et oublie l'historique déjà lu | **persistance JPA** : H2 en mode fichier ou une base externe pour les deux. Pour le moniteur en Kafka, un nouveau groupe qui relit le topic depuis le début |
| **Coût de la diffusion** | (N moins 1) demandes et (N moins 1) releases par repas : 10 messages pour N = 5, charge en N² par tour de table | en affectation NEIGHBOR, ne parler qu'aux deux voisins (version du TP) ; ou une diffusion par arbre. La diffusion à tous reste nécessaire pour ROTATING |
| **Un philosophe bloqué ralentit toute la table** | l'ordre strict des tickets propage l'attente (1 repas en 20 s pendant la pause de P2) | détecter un voisin suspendu et le contourner, ce qui demande un détecteur de pannes |
| **Un message sorti de Kafka avant d'être traité** | l'offset est validé dès que le message est déposé dans la file mémoire du `TokenNode` ; un crash entre les deux le perd | valider l'offset après traitement (validation manuelle), au prix de doublons, déjà absorbés par `requestId` et `seq` |

*Tableau 11. Les limites assumées du projet.*

Il faut garder en tête la distinction entre arrêt **temporaire** (processus suspendu, réseau coupé), sans danger car les messages attendent, et arrêt **définitif** avec perte d'état, que le protocole ne sait pas traiter. C'est l'arrêt temporaire que montrent `token-pause-demo.sh` et `TokenHttpTest`.

# 12. Difficultés rencontrées et solutions

| Difficulté | Cause | Solution |
|------------------|--------------------------------|--------------------------------------------------|
| Rendre la course reproductible | une condition de course n'apparaît que par hasard, un test qui échoue une fois sur dix est inutilisable | forcer l'ordre : `CyclicBarrier` pour naive, pause configurable de 200 ms (`unsafe-delay-ms`) pour unsafe |
| Interblocage visible en direct | avec des pauses aléatoires, il met longtemps à apparaître | `naive-pause-ms` (1,5 s) entre les deux fourchettes dans `run-local.sh naive`, et `@Timeout` partout pour que la suite ne bloque jamais |
| Faux chevauchements dans le moniteur | l'ordre d'arrivée des événements n'est pas l'ordre causal | fusionner les horloges de Lamport (superviseur, jetons), `DONE` envoyé avant la libération. Contre-épreuve : 48 à 59 faux chevauchements sans fusion |
| Faux chevauchements en Kafka | plusieurs partitions pour les événements : 14 fausses violations | une seule partition pour `philosopher-events` |
| Reprise lente après arrêt du superviseur | cache de réponses d'Eureka de 30 s : reprise en 26 s | réglé à 3 s, reprise en 9 s |
| Mémoire de Docker Desktop | 8 JVM et Kafka dans 3,8 Go. Limites de 300 Mo trop justes | `-Xmx160m`, `mem_limit` par conteneur (total 3 320 Mo), consommation réelle de 2,3 à 2,5 Go |
| Adresses de Kafka | un client joint l'adresse annoncée par le broker, pas celle de la première connexion | deux listeners : `INTERNAL://kafka:19092` et `EXTERNAL://localhost:9092` |
| Messages d'un lancement précédent dans Kafka | Kafka garde les messages mais l'état des philosophes repart de zéro | `run-local.sh ... kafka` supprime les topics au démarrage, et `docker compose down -v` entre deux lancements |
| Doublons dus aux retries | une réponse perdue fait renvoyer une requête arrivée | `requestId` unique et `seq` par transfert |
| Mac en veille profonde | Eureka expire les inscriptions | les messages remis en file repartent à la réinscription, le protocole reprend seul |

*Tableau 12. Difficultés et solutions.*

La difficulté intellectuelle principale est restée la même du début à la fin : un test vert ne dit rien tant qu'on n'a pas vu qu'il pouvait être rouge. D'où l'habitude, appliquée plusieurs fois, de casser volontairement la correction pour vérifier que le test le détecte (contre-épreuve de Lamport, 14 fausses violations avec plusieurs partitions).

# 13. Utilisation de l'IA

**Outils utilisés.** Le projet a été réalisé en quatre sessions de travail avec **Claude Code** (l'assistant de programmation d'Anthropic, utilisé dans VS Code, modèles de la famille Claude) : écriture et modification du code, des tests, des Dockerfiles, des scripts, et rédaction de la documentation et de ce rapport. Une spécification écrite à l'avance (`docs/SPEC.md`) fixait le périmètre, les technologies et le niveau de simplicité attendus, et chaque session se terminait par un commit, un tag et un push.

**Ce qui est vérifiable par n'importe qui** (et que j'ai fait vérifier par des moyens indépendants de l'IA) :

- les tests : 97 tests automatiques, dont des tests qui prouvent chaque faille avant de prouver sa correction ;
- les contre-épreuves : la correction est désactivée volontairement pour vérifier que les tests deviennent rouges ;
- les expériences rejouables : chaque chiffre de ce rapport vient d'une commande indiquée dans `docs/results/` (logs, `docker stats`, `kafka-consumer-groups`), que l'on peut relancer ;
- la reproductibilité : le dépôt a été cloné dans un dossier vide et ses instructions suivies à la lettre, avec `./mvnw clean verify`, `./scripts/run-local.sh locked` et `MODE=token TRANSPORT=kafka docker compose up`.

**Ce que j'ai compris moi-même** et que je peux expliquer sans le code : les conditions de Coffman et laquelle chaque mode casse (LOCKED : attente en tenant une ressource, TOKEN : pas de réquisition), pourquoi « vérifier puis prendre » n'est pas atomique, pourquoi le ticket de Lamport donne un ordre total et d'où vient l'absence de famine, le rôle de `requestId` et de `seq`, la différence entre partition, clé et groupe de consommateurs, et pourquoi une seule partition pour les événements. Chaque fichier de `docs/results/` se termine par une section « Ce que je dois savoir expliquer », préparée pour l'oral, et `docs/SOUTENANCE.md` rassemble les questions probables et un parcours du code.

**Limites de cet usage.** Une IA peut écrire un code qui passe ses propres tests mais qui est faux : c'est la raison pour laquelle les tests de failles et les contre-épreuves existent. Les chiffres de ce rapport sont ceux des mesures consignées dans le dépôt, pas des estimations. Les preuves de la section 6.5 sont informelles et n'ont pas été vérifiées par un outil.

# 14. Conclusion

Le projet suit le chemin du sujet : philosophes gâtés où le chevauchement est la norme, superviseur naïf et ses trois failles démontrées (course, interblocage, libération non autorisée), verrou qui supprime la course et l'interblocage mais pas l'inéquité, puis protocole à jetons sans point central. Ce dernier est le plus riche : une règle unique, un ordre total par ticket de Lamport, une exclusion mutuelle qui repose sur l'unicité du jeton, un interblocage évité par la cession à plus ancien, une famine évitée en gardant son ticket.

Le compromis mesuré est net : **équité contre débit**. TOKEN ramène l'écart entre philosophes de 7 à 20 % à 0 à 2 %, au prix de deux fois moins de repas et de 10 messages par repas au lieu de deux échanges avec un superviseur. Kafka apporte la reprise après panne du moniteur et un couplage plus faible, au prix de 2 à 3 fois plus de latence et d'un broker à exploiter. Resilience4j permet de survivre à l'arrêt d'un service sans perdre de message tant que le processus survit.

Le projet est honnête sur ce qu'il ne fait pas : un jeton perdu avec son détenteur reste perdu, un philosophe redémarré avec un état neuf peut dupliquer un jeton, le superviseur et le moniteur oublient tout au redémarrage, et les tests ne remplacent pas une vérification formelle. Les pistes de solution (persistance JPA, échange au démarrage, ZooKeeper) sont identifiées. Avec plus de temps, l'étape suivante serait la partie 3.4, une seconde solution fondée sur un verrou distribué, à comparer à celle-ci.
