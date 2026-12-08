# Résultats : parties 2, 3.1 et 3.2 (superviseur)

Tag : `v2-supervisor`. Mesures faites le 1er décembre 2026 (Java 21, macOS, 5 philosophes).

## Rappel des modes

| Mode | Philosophe | Superviseur |
|---|---|---|
| naive (partie 2) | une fourchette à la fois, Fi puis F(i+1) : `GET /forks/{id}` puis `POST /forks/{id}/take` | aucun contrôle : `take` donne la fourchette même si elle est prise, `release` accepte n'importe qui |
| unsafe (3.1) | `POST /forks/take-pair`, réessaie si refusé | vérifie les deux puis réserve les deux, **sans verrou**, avec 200 ms entre les deux étapes |
| locked (3.2) | même code que unsafe | `ReentrantLock` autour de "vérifier les deux puis réserver les deux", `release` vérifie le propriétaire |
| fair (après le rendu) | même code que unsafe | comme locked, avec `ReentrantLock(true)` et une file servie dans l'ordre d'arrivée (voir plus bas) |

Code : [ForkService.java](../../supervisor-service/src/main/java/com/philosophers/supervisor/ForkService.java) (superviseur),
[NaiveForkStrategy.java](../../philosopher-service/src/main/java/com/philosophers/philosopher/NaiveForkStrategy.java) et
[PairForkStrategy.java](../../philosopher-service/src/main/java/com/philosophers/philosopher/PairForkStrategy.java) (philosophe).

Les tests de failles sont dans [SupervisorModesTest.java](../../philosopher-service/src/test/java/com/philosophers/philosopher/SupervisorModesTest.java).
Ils utilisent les vraies stratégies du philosophe et le vrai `ForkService`, appelés en mémoire (sans HTTP) pour être rapides et reproductibles.
Chaque test a un `@Timeout(30)` et chaque attente un délai maximum : un interblocage ne peut pas bloquer `./mvnw verify`.

## Faille 1 : double attribution en naive (course "vérifier puis prendre")

- **Scénario** : P0 (F0, F1) et P1 (F1, F2) veulent F1 en même temps. Les deux demandent "F1 est-elle libre ?", les deux reçoivent "oui", puis les deux la prennent.
- **Test** : `demonstratesNaiveDoubleAssignment`. Pour rendre la course certaine, le faux client attend (`CyclicBarrier`) que P0 et P1 aient tous les deux vérifié F1 avant de répondre. On force ainsi l'ordre "vérifier, vérifier, prendre, prendre".
- **Résultat** : les deux `acquire()` réussissent. P0 et P1 mangent en même temps avec F1. Le superviseur écrit `Double attribution : F1 appartient à P0 et est donnée à P1 (aucun contrôle en mode naive)`.
- **Correction (locked)** : `lockedPreventsDoubleAssignment`. Avec le verrou, un seul des deux obtient F1 et l'autre attend. Dès que le premier rend ses fourchettes, le second mange.

## Faille 2 : interblocage en naive

- **Scénario** : les 5 philosophes ont faim en même temps. Chacun prend sa première fourchette Fi puis attend F(i+1), que son voisin tient. Personne ne lâche rien : tout le monde attend pour toujours.
- **Test** : `demonstratesNaiveDeadlock`. Les 5 démarrent ensemble (`CountDownLatch`), avec une pause de 300 ms entre les deux fourchettes. Après 1,5 s, aucun `acquire()` n'est terminé et le superviseur montre que Pi tient Fi pour tout i. Le test se termine par `shutdownNow()`, qui interrompt les attentes.
- **Résultat en conditions réelles** (`./scripts/run-local.sh naive`) : interblocage visible environ 20 s après le lancement, dès le premier repas. Le dashboard affiche en rouge "Interblocage : les 5 philosophes ont faim et chacun tient une seule fourchette". La table du superviseur indique F0 à P0, F1 à P1, ..., F4 à P4. `GET /forks` renvoie `{"mode":"naive","owners":[0,1,2,3,4],"servedOrder":[]}`. Le log de chaque philosophe s'arrête sur `P2 tient F2, attend F3`.
- **Correction (locked)** : `lockedPreventsDeadlock`, même départ simultané. Avec `take-pair`, on obtient les deux fourchettes ou aucune, donc personne ne garde une fourchette en attendant l'autre. Les 5 philosophes mangent tous.

## Faille 3 : libération par un non-propriétaire (naive)

- **Scénario** : suite de la faille 1. Le superviseur n'a retenu que le dernier preneur de F1 (par exemple P1). P0 croit aussi tenir F1, finit de manger et la rend. Le superviseur accepte sans vérifier : F1 redevient libre alors que P1 mange encore avec, et un troisième pourrait la prendre.
- **Test** : `demonstratesNaiveReleaseByNonOwner`. Après la course, le perdant rend ses fourchettes : `ownerOf(1) == -1` et `GET /forks/1` répond "libre". Log : `P0 rend F1 qui appartient à P1 : accepté sans contrôle (mode NAIVE)`.
- **Correction (locked)** : `lockedRefusesReleaseByNonOwner`. Le superviseur refuse (`Refusé : P1 veut rendre F1 qui appartient à P0`) et F1 reste à P0.

## Faille 4 : double attribution en unsafe sous requêtes simultanées

- **Scénario** : `take-pair` vérifie que F0 et F1 sont libres, attend 200 ms (`supervisor.unsafe-delay-ms`), puis réserve. Pendant ces 200 ms, P1 vérifie F1 et F2, qu'il trouve libres lui aussi.
- **Tests** : `demonstratesUnsafeDoubleAssignmentUnderSimultaneousRequests`, avec les vraies stratégies et `ExecutorService` + `CountDownLatch` : les deux obtiennent leur paire. Au niveau du superviseur seul, `ForkServiceTest.unsafeTakePairUnderSimultaneousRequestsGivesTheForkTwice` donne 2 réservations accordées sur 2.
- **Résultat en conditions réelles** (`./scripts/run-local.sh unsafe`, 50 repas) : 2 doubles attributions lors d'une exécution, 4 lors d'une autre. Le dashboard affiche en rouge "2 violation(s)" : "P0 et P1 mangent en même temps avec la fourchette F1", "P1 et P2 mangent en même temps avec la fourchette F2".
- **Correction (locked)** : `ForkServiceTest.lockedTakePairUnderSimultaneousRequestsGivesTheForkOnce` donne 1 réservation sur 2. En conditions réelles (`./scripts/run-local.sh locked`, 50 repas) : "Aucune violation", 10 repas pour chacun, et le superviseur affiche à la fin :
  `Tous les philosophes ont fini. Ordre de service (50 repas) : [4, 1, 3, 2, 0, 4, 1, 3, 0, 2, ...]`.

## Ce que locked ne corrige pas : la famine résiduelle

- **Test** : `measuresResidualStarvationWithLocked`. 5 philosophes LOCKED mangent sans fin pendant 3 s (réflexion 0 à 2 ms, repas 5 à 10 ms), puis on compte les repas de chacun.
- **Résultats** (5 exécutions) :

| Exécution | Repas par philosophe (P0 à P4) | Écart max - min |
|---|---|---|
| 1 | 129, 129, 128, 136, 115 | 21 (15 %) |
| 2 | 134, 118, 134, 128, 123 | 16 (12 %) |
| 3 | 133, 125, 134, 119, 130 | 15 (11 %) |
| 4 | 121, 130, 119, 116, 133 | 17 (13 %) |
| 5 | 133, 124, 133, 125, 129 | 9 (7 %) |

- **Lecture** : personne n'est bloqué pour toujours (chacun mange plus d'une centaine de fois), mais les repas ne sont pas équitables : un écart de 7 à 15 % apparaît. Le verrou garantit la **sûreté** (jamais deux voisins avec la même fourchette) et l'absence d'interblocage, pas l'**équité**. Rien n'empêche deux voisins de se relayer et de laisser passer le philosophe du milieu à chaque fois, car le superviseur ne garde pas de file d'attente : celui qui redemande au bon moment gagne. Le mode TOKEN (partie 3.3) traitera ce point avec une file triée par (ts, philosopherId), et le mode fair, ajouté après le rendu, avec une file d'attente dans le superviseur (voir plus bas).

## Après le rendu : le superviseur équitable (mode fair)

Branche `ameliorations`, mesures du 8 décembre 2026 (même Mac, Java 21). `supervisor.mode=fair` et `philosopher.mode=FAIR` (le code du philosophe est celui de LOCKED : `take-pair`, puis nouvel essai toutes les `philosopher.poll-ms`).

- **Verrou équitable** : `new ReentrantLock(true)`. Les threads qui attendent le verrou passent dans l'ordre d'arrivée. Seul, il ne suffit pas : le verrou n'est tenu que quelques microsecondes, et un philosophe refusé le rend aussitôt. L'injustice de LOCKED ne vient pas de l'accès au verrou, mais de qui trouve ses fourchettes libres au moment où il redemande.
- **File d'attente servie dans l'ordre d'arrivée** : à son premier `take-pair` refusé, le philosophe prend place en fin de file (une `LinkedHashMap`, sous le verrou). Il garde sa place quand il redemande. Il est servi si ses deux fourchettes sont libres **et** qu'aucun philosophe arrivé avant lui n'attend l'une d'elles. Deux philosophes sans fourchette commune restent servis en parallèle (P3 n'attend pas derrière P0).
- **Philosophe silencieux** : chaque nouvel essai met à jour son heure de passage. Un philosophe qui n'a pas redemandé depuis `supervisor.fair-timeout-ms` (3 s par défaut ; un philosophe vivant redemande toutes les 100 ms) est retiré de la file, avec le log `P0 silencieux depuis 3012 ms : retiré de la file d'attente`. Sans cela, un philosophe arrêté en tête de file bloquerait ses voisins pour toujours.
- `release` vérifie le propriétaire, comme en locked. Le dashboard affiche la file (`GET /forks` renvoie maintenant `waiting`).

Code : [ForkService.java](../../supervisor-service/src/main/java/com/philosophers/supervisor/ForkService.java), méthodes `takePairInArrivalOrder` et `removeSilent`.

### Tests

| Test ([ForkServiceTest](../../supervisor-service/src/test/java/com/philosophers/supervisor/ForkServiceTest.java)) | Scénario | Résultat |
|---|---|---|
| `lockedLetsAGreedyNeighborOvertake` | P1 tient F1, F2 ; P0 attend F1 ; P1 rend puis redemande aussitôt | locked : P1 repasse devant P0 |
| `fairServesTheWaitingPhilosopherFirst` | même scénario | fair : P1 est refusé, P0 est servi au tour suivant |
| `fairServesInArrivalOrderButKeepsDisjointPhilosophersParallel` | P0, P2, P4 en file ; P3 sans fourchette commune avec P0 | P3 servi tout de suite ; à la libération, P0 (premier arrivé) passe avant P2 et P4 |
| `fairRemovesASilentPhilosopherFromTheQueue` | P0 en file puis muet, délai de 100 ms | P4 refusé tant que P0 est en file, servi après 150 ms |
| `fairRefusesReleaseByNonOwnerLikeLocked` | P1 rend des fourchettes qu'il ne tient pas | refusé |

### Équité comparée : LOCKED, FAIR, TOKEN

Test [FairnessComparisonTest](../../philosopher-service/src/test/java/com/philosophers/philosopher/FairnessComparisonTest.java) : 5 philosophes, réflexion 0 à 2 ms, repas 5 à 10 ms, 3 s sans fin pour chaque mode, après 3 s de chauffe de la JVM (sans chauffe, le premier mode mesuré sert jusqu'à deux fois moins de repas). Cinq exécutions, 0 violation dans toutes :

| Exécution | LOCKED : repas P0 à P4 | Total | Écart | FAIR : repas P0 à P4 | Total | Écart | TOKEN : repas P0 à P4 | Total | Écart |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 119, 113, 121, 114, 119 | 586 | 7 % | 57, 57, 57, 58, 58 | 287 | 2 % | 106, 106, 107, 107, 106 | 532 | 1 % |
| 2 | 120, 124, 110, 113, 116 | 583 | 11 % | 111, 111, 111, 112, 111 | 556 | 1 % | 103, 104, 104, 104, 103 | 518 | 1 % |
| 3 | 127, 128, 125, 132, 123 | 635 | 7 % | 60, 60, 60, 60, 59 | 299 | 2 % | 112, 111, 112, 112, 111 | 558 | 1 % |
| 4 | 135, 134, 129, 133, 120 | 651 | 11 % | 65, 65, 65, 65, 65 | 325 | 0 % | 58, 59, 59, 59, 58 | 293 | 2 % |
| 5 | 119, 135, 120, 134, 127 | 635 | 12 % | 117, 117, 117, 117, 118 | 586 | 1 % | 119, 120, 119, 119, 120 | 597 | 1 % |

| | LOCKED | FAIR | TOKEN |
|---|---|---|---|
| Écart entre philosophes | 7 à 12 % | **0 à 2 %** | 1 à 2 % |
| Repas en 3 s (total) | 583 à 651 | 287 à 325 **ou** 556 à 586 | 293 **ou** 518 à 597 |
| Point central | oui | oui | non |
| Messages par repas | `take-pair` (et ses nouveaux essais) + `release-pair` | idem | 10 pour N = 5 |

**Lecture.**

- FAIR supprime la famine résiduelle de LOCKED : l'écart tombe de 7 à 12 % à 0 à 2 % (un repas d'écart au plus), le même niveau que TOKEN. L'équité ne demande donc pas de supprimer le superviseur : il suffit qu'il garde une file.
- Le débit de FAIR est **bimodal** : soit presque celui de LOCKED (556 à 586, 5 % de moins), soit la moitié (287 à 325). C'est l'effet de convoi déjà vu en TOKEN. Si l'ordre d'arrivée forme une chaîne de voisins (P0, puis P1, puis P2...), P1 attend F1 que tient P0, P2 attend derrière P1 parce que P1, arrivé avant, veut F2, et ainsi de suite : un seul philosophe mange à la fois, alors que deux pourraient. Si l'ordre alterne (P0, P2, P4...), deux mangent en même temps. La table reste dans le régime où elle est tombée au départ, d'où deux groupes de valeurs. TOKEN montre le même phénomène (exécution 4).
- LOCKED garde le meilleur débit parce qu'il sert n'importe qui dont les deux fourchettes sont libres, au prix de l'équité.

## Horloges de Lamport causales

- Le philosophe envoie chaque requête avec `horloge + 1`. Le superviseur fait `max(la sienne, reçue) + 1` et répond avec son horloge **lue après l'opération**. Le philosophe fusionne cette réponse (`max + 1`).
- Conséquence : si A rend F1 et que B la prend ensuite, on a la chaîne DONE de A < release de A < horloge du superviseur à la libération ≤ réponse à B < EATING de B. Dans l'ordre (lamport, philosopherId) du moniteur, "A rend" précède donc toujours "B prend".
- **Tests** ([LamportCausalityTest.java](../../philosopher-service/src/test/java/com/philosophers/philosopher/LamportCausalityTest.java)) :
  - `releaseByAPrecedesTakeByBInLockedMode` et `...InNaiveMode` : A part avec une horloge à 100, B à 0. Le EATING de B est bien supérieur au DONE de A.
  - `twoHundredMealsShowNoOverlapInLamportOrder` : 200 repas en locked, avec un moniteur qui ne renvoie pas d'horloge (seul le superviseur relie les horloges). Les événements sont rejoués dans l'ordre de Lamport à travers le vrai `ForkConflictVerifier` du moniteur : 0 chevauchement.
  - **Contre-épreuve** : en désactivant la fusion de l'horloge du superviseur côté philosophe, les deux premiers tests échouent ("EATING de B (2) doit suivre DONE de A (102)") et le troisième trouve 48 à 59 faux chevauchements. Les tests mesurent donc bien la causalité.

## Résilience (Resilience4j)

Configuration dans [application.yml](../../philosopher-service/src/main/resources/application.yml) du philosophe, sur chaque appel de `SupervisorClient` :
- `@Retry` : 3 essais, attente de 500 ms puis 1 s (backoff exponentiel) ;
- `@CircuitBreaker` : il s'ouvre si au moins 50 % des 6 derniers appels échouent (minimum 3 appels), reste ouvert 10 s, puis passe demi-ouvert et laisse passer 2 appels de test ;
- fallback (sur `@Retry`, donc après le dernier essai) : le philosophe patiente 2 s, puis la stratégie réessaie.

**Test automatique** : [SupervisorResilienceTest.java](../../philosopher-service/src/test/java/com/philosophers/philosopher/SupervisorResilienceTest.java) (`@SpringBootTest`, `RestTemplate` simulé) : 3 appels puis fallback, circuit OPEN, aucun appel réseau tant qu'il est ouvert, puis HALF_OPEN et CLOSED quand le « superviseur » répond de nouveau.

**Scénario réel** : `./scripts/run-local.sh locked --philosopher.meals=0`, puis dans un autre terminal `./scripts/resilience-demo.sh 30` (arrêt du superviseur pendant 30 s, puis redémarrage). Extrait du log de P0, simplifié :

```
16:50:05 INFO P0 mange (repas 2), fourchettes F0 et F1
16:50:06 WARN Retry supervisor : essai 1 échoué (I/O error on POST .../forks/release-pair: ... failed to respond)
16:50:07 WARN Retry supervisor : essai 2 échoué (I/O error on POST .../forks/release-pair: Connect ... refused)
16:50:08 WARN Circuit breaker supervisor : State transition from CLOSED to OPEN
16:50:08 WARN P0 : superviseur indisponible (ResourceAccessException ...), nouvel essai dans 2000 ms
16:50:10 WARN P0 : superviseur indisponible (CallNotPermittedException: CircuitBreaker 'supervisor' is OPEN ...)
16:50:18 WARN Circuit breaker supervisor : State transition from OPEN to HALF_OPEN
16:50:18 WARN Retry supervisor : essai 1 échoué (superviseur introuvable dans Eureka), nouvel essai dans 500 ms
16:50:18 WARN Circuit breaker supervisor : State transition from HALF_OPEN to OPEN
...                                   (le cycle OPEN, 10 s, HALF_OPEN, échec, OPEN se répète)
16:50:36                              redémarrage du superviseur
16:50:40 WARN Circuit breaker supervisor : State transition from OPEN to HALF_OPEN
16:50:44 WARN Circuit breaker supervisor : State transition from HALF_OPEN to CLOSED
16:50:45 INFO P0 mange (repas 3), fourchettes F0 et F1
```

Ce qu'on observe :
1. **Retry** : à l'arrêt, chaque appel est essayé 3 fois. Les attentes de 500 ms puis 1 s se lisent dans les horodatages.
2. **Circuit breaker** : après 3 échecs, le circuit s'ouvre. Ensuite les appels échouent tout de suite (`CallNotPermittedException`), sans attendre le timeout réseau, et le superviseur n'est plus sollicité.
3. **Fallback** : les philosophes ne plantent pas. Ils patientent 2 s puis réessaient, et l'état "a faim" reste affiché sur le dashboard.
4. **Eureka** : environ 12 s après l'arrêt, l'erreur change : on ne lit plus "connexion refusée" mais "superviseur introuvable dans Eureka". L'instance a été retirée de l'annuaire.
5. **Reprise** : P0 mange de nouveau 9 s après le redémarrage, le temps que le superviseur se réinscrive dans Eureka, que le philosophe rafraîchisse son cache (5 s) et que le circuit repasse demi-ouvert. 30 repas ont suivi dans les 30 s. Lors du premier essai, la reprise prenait 26 s, à cause du cache de réponses du serveur Eureka (30 s par défaut). Il est maintenant réglé à 3 s (`response-cache-update-interval-ms` dans discovery-server).
6. **Limite** : le superviseur garde l'état en mémoire. Après redémarrage, il a oublié qui tenait quoi : il a refusé la libération de P0 (`Refusé : P0 veut rendre F0 qui appartient à personne`), et P0 a simplement continué. Aucune violation n'a été observée, mais un philosophe qui serait en train de manger au moment du redémarrage pourrait voir son voisin prendre une fourchette qu'il utilise encore. Pour l'éviter, il faudrait persister l'état ou le reconstruire auprès des philosophes, ce qui est hors du périmètre de cette partie.

## Ce que je dois savoir expliquer

- **Pourquoi naive donne deux fois la même fourchette ?** "Regarder si c'est libre" et "prendre" sont deux requêtes séparées. Entre les deux, un voisin peut regarder aussi : les deux voient "libre" et les deux prennent. C'est une **condition de course** (check-then-act).
- **Pourquoi naive se bloque ?** Chacun prend sa fourchette de gauche puis attend celle de droite. Si tout le monde a pris sa gauche en même temps, chacun attend son voisin en cercle : c'est un **interblocage**. Les quatre conditions de Coffman sont réunies : exclusion mutuelle, attente en tenant une ressource, pas de réquisition, attente circulaire.
- **Pourquoi unsafe ne suffit pas ?** Demander les deux fourchettes d'un coup supprime l'attente en tenant une ressource, donc l'interblocage. Mais sans verrou, deux requêtes simultanées peuvent encore toutes deux "vérifier" avant que l'une "réserve" : la course existe toujours, côté serveur cette fois.
- **Ce que fait le verrou** : un seul thread à la fois exécute "vérifier les deux, réserver les deux". L'opération devient **atomique**, la course disparaît. En plus, `release` vérifie le propriétaire.
- **Ce que le verrou ne fait pas** : il ne rend pas les choses **équitables**. Un philosophe peut manger moins souvent que les autres (écart mesuré de 7 à 15 %). C'est la **famine**, à ne pas confondre avec l'interblocage : dans l'interblocage personne n'avance, dans la famine certains avancent moins.
- **Le mode fair (après le rendu)** : un verrou équitable ne suffit pas, parce que l'injustice vient de qui trouve ses fourchettes libres, pas de l'accès au verrou. Il faut une file : on ne passe pas devant un philosophe arrivé avant soi qui attend une de nos fourchettes. Écart de 0 à 2 %, comme TOKEN, mais avec un point central. Le prix : un débit qui peut tomber de moitié si la file forme une chaîne de voisins (effet de convoi). Un philosophe muet depuis 3 s sort de la file.
- **Lamport** : l'horloge ne mesure pas le temps réel, elle respecte la **causalité**. Comme le superviseur et le philosophe échangent leurs horloges (max + 1 à chaque réception), "A rend la fourchette" a toujours un numéro plus petit que "B prend la fourchette". Le moniteur peut donc trier par (lamport, philosopherId) sans inventer de faux chevauchements. Sans cet échange, on en compte une cinquantaine sur 200 repas.
- **Resilience4j** : **Retry** réessaie un appel raté (avec des attentes qui doublent). **Circuit breaker** arrête d'appeler un service qui ne répond plus, puis reteste de temps en temps. **Fallback** est le plan B quand tout a échoué : ici, patienter puis réessayer.
- **SPOILED et violations** : en SPOILED, aucune fourchette n'est partagée. Le dashboard affiche donc les chevauchements en gris comme "attendus". Dans les autres modes, un chevauchement est une vraie erreur et il est affiché en rouge.
