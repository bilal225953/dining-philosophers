# Résultats : partie 3.3 (mode TOKEN, sans superviseur)

Tag : `v3-distributed`. Mesures faites le 1er décembre 2026 (Java 21, macOS, 5 philosophes).
Explication du protocole, preuves et traces commentées : [../protocole-tokens.md](../protocole-tokens.md).

## Tests automatiques

Tous ont un `@Timeout` : un interblocage ne peut pas bloquer `./mvnw verify`.

| Test | Ce qui est vérifié | Résultat |
|---|---|---|
| [TokenNodeTest](../../philosopher-service/src/test/java/com/philosophers/philosopher/TokenNodeTest.java) (JUnit + Mockito, 18 tests) | Pi détient Fi au départ ; diffusion de la demande ; règle d'attribution (jeton au plus ancien, départage par numéro, jeton gardé si personne n'en veut) ; cession par un affamé à plus ancien ; refus de céder pendant un repas ; ts d'origine conservé ; doublon de `requestId` ignoré (y compris demande arrivée après son release) ; jeton avec `seq` <= dernier vu ignoré ; horloge fusionnée pour demande, jeton et release | vert |
| `TokenProtocolTest.fiveHungryPhilosophersEat200MealsWithoutViolationOrDeadlock` | 5 philosophes affamés dès le départ, 40 repas chacun, réseau en mémoire avec délais aléatoires (messages réordonnés) | 200 repas, 0 violation dans l'ordre de Lamport, tous finissent |
| `TokenProtocolTest.threePhilosophersEachHoldingTheirOwnTokenDoNotDeadlock` | N = 3, chacun tient son jeton et attend celui du voisin (tableau pas à pas de la doc) | P0, puis P1, puis P2 mangent |
| `TokenProtocolTest.rotatingAssignmentEats200MealsWithoutViolation` | `forks.assignment=ROTATING` | 200 repas, 0 violation |
| `TokenProtocolTest.tokenIsFairerThanLocked` | équité, voir ci-dessous | écart TOKEN <= 5 % |
| [TokenHttpTest](../../philosopher-service/src/test/java/com/philosophers/philosopher/TokenHttpTest.java)`.fivePhilosophersOverHttpEat200MealsWithoutViolation` | 5 applications Spring Boot complètes dans la JVM du test, vrai HTTP entre elles, faux moniteur HTTP | 200 repas en 2,6 s, 0 violation |
| `TokenHttpTest.slowThenStoppedPhilosopherIsRetriedThenEveryoneResumes` | P2 lent (réponses en 1,2 s, délai de lecture 0,5 s) pendant 3 s, puis arrêté (503) pendant 3 s, puis de retour | retry et fallback observés (métriques), circuit `peer-2` ouvert, circuits `peer-0` et `peer-3` restés fermés, puis 75 repas sur 75, 0 violation |
| [TokenDashboardTest](../../monitor-service/src/test/java/com/philosophers/monitor/TokenDashboardTest.java) | dashboard : détenteur de chaque jeton, "en transit", plus grand `seq` en cas de lecture pendant un transfert, demande en cours avec son ts | vert |

`./mvnw clean verify` : 7 tests dans common, 14 dans monitor-service, 10 dans supervisor-service, 46 dans philosopher-service. Tous verts.

## Équité : TOKEN comparé à LOCKED

Mêmes réglages que la mesure de la session précédente (5 philosophes, réflexion 0 à 2 ms, repas 5 à 10 ms, 3 s sans fin). Cinq exécutions du test `tokenIsFairerThanLocked` :

| Exécution | TOKEN : repas P0 à P4 | Écart TOKEN | LOCKED : repas P0 à P4 | Écart LOCKED |
|---|---|---|---|---|
| 1 | 60, 60, 60, 60, 60 | 0 % | 126, 135, 127, 129, 131 | 7 % |
| 2 | 60, 59, 59, 59, 59 | 2 % | 114, 135, 127, 131, 135 | 16 % |
| 3 | 60, 60, 60, 59, 59 | 2 % | 128, 126, 135, 131, 126 | 7 % |
| 4 | 60, 60, 60, 60, 59 | 2 % | 119, 133, 124, 121, 138 | 14 % |
| 5 | 59, 59, 59, 59, 58 | 2 % | 110, 129, 119, 118, 137 | 20 % |

- **Équité** : TOKEN sert les demandes dans l'ordre des tickets de Lamport. L'écart entre philosophes tombe à 0 à 2 % (un repas d'écart au plus), contre 7 à 20 % pour LOCKED (7 à 15 % mesurés à la session précédente).
- **Débit** : TOKEN sert environ deux fois moins de repas. Pour respecter l'ordre, un philosophe prioritaire garde un jeton qu'il ne peut pas encore utiliser, et son voisin moins prioritaire attend alors que sa fourchette est libre (effet de convoi). Dans `./mvnw verify`, avec une JVM déjà chaude, TOKEN monte à environ 118 repas par philosophe (écart 1 %), LOCKED reste vers 130.

## Démo en conditions réelles

Eureka, moniteur et 5 philosophes, chacun dans sa JVM (`java -Xmx256m -jar`), HTTP entre eux.

| Scénario | Résultat |
|---|---|
| Réglages par défaut (10 repas chacun, réflexion 1 à 3 s, repas 1 à 2 s) | 50 repas, 10 par philosophe, "Aucune violation", attente moyenne 2,3 à 2,5 s, table des jetons visible (par exemple F0 chez P4 seq 19, F2 chez P2 seq 18) |
| Stress : réflexion 0 ms, repas 0 à 5 ms, sans fin | 1 509 repas en 26 s, "Aucune violation", 2 cessions par un philosophe affamé |
| Jetons échangés, par paire | uniquement entre voisins (P0 et P1, P1 et P2, ..., P4 et P0) : 94 transferts sur 50 repas, environ 3 100 sur 1 509 repas (2 par repas) |
| Messages de demande reçus | 200 pour 50 repas (4 par repas : diffusion aux N - 1 autres) |
| P2 suspendu 20 s (`scripts/token-pause-demo.sh 20`, SIGSTOP puis SIGCONT) | chez les voisins : retry (délai de lecture dépassé), circuit `peer-2` OPEN, messages remis en file, HALF_OPEN puis CLOSED 6 s après la reprise. 1 repas servi pendant la pause, 147 dans les 30 s après la reprise, 0 violation |

Pendant une première exécution, le Mac s'est mis en veille profonde. Au réveil, Eureka avait expiré les inscriptions (`P2 introuvable dans Eureka`) : les envois ont échoué, ont été remis en file, puis sont partis dès la réinscription. Le protocole a repris seul, sans violation.

## Après le rendu (branche `ameliorations`)

Mesures du 8 décembre 2026, même Mac. Explication de la persistance : [../protocole-tokens.md](../protocole-tokens.md), section 7.

### Persistance des jetons : tests

| Test | Ce qui est vérifié | Résultat |
|---|---|---|
| [TokenPersistenceTest](../../philosopher-service/src/test/java/com/philosophers/philosopher/TokenPersistenceTest.java)`.restartedPhilosopherReloadsItsStateInsteadOfRecreatingItsToken` | consigne : P2 donne F2 à P1, est arrêté brutalement avant que le jeton parte (sa file d'envoi est perdue), puis relancé sur la même base | P2 relancé ne détient rien, renvoie F2 avec le même `seq` ; P1 mange ; jamais deux détenteurs pour F2 ; à la fin un jeton par fourchette |
| `withoutPersistenceTheRestartedPhilosopherCreatesASecondToken` | contre-épreuve : même arrêt, base neuve au redémarrage | P2 recrée F2 alors que P1 le détient : **2 jetons pour F2** |
| `randomCrashesAndRestartsNeverDuplicateNorLoseAToken` | 300 exécutions de 400 étapes : messages livrés au hasard (une file FIFO par paire, comme `HttpOutbox` ou une partition Kafka), faims et fins de repas au hasard, arrêts brutaux et redémarrages de **n'importe quel** philosophe à n'importe quel moment (en plein repas, jeton en transit, demande en cours). Après chaque étape : détenteurs de chaque fourchette (la base pour un philosophe arrêté) et voisins qui mangent ensemble. Puis plus de panne | **0** exécution avec deux jetons, **0** violation ; à la fin, tout le monde a mangé et chaque fourchette a exactement un jeton |
| `withoutPersistenceRandomCrashesDuplicateTokens` | mêmes 300 exécutions, base neuve à chaque redémarrage | **297** exécutions sur 300 avec un jeton dupliqué, **599** violations, 24 tables qui ne se calment jamais (un jeton qui fait des allers-retours entre deux files de demandes incohérentes) |
| `pendingRequestsSurviveARestart` | P2 connaît la demande de P3, s'arrête, redémarre | la demande de P3 est rechargée, la sienne est annulée (release rediffusé), P3 mange |
| [TokenHttpTest](../../philosopher-service/src/test/java/com/philosophers/philosopher/TokenHttpTest.java)`.restartedPhilosopherReloadsItsTokensFromItsH2File` | 5 applications complètes en HTTP réel, une base H2 **sur fichier** chacune ; on attend que P2 réfléchisse après avoir donné F2, on ferme son application, on lit son fichier, on la relance (même port, même fichier) | fichier de P2 à l'arrêt : `IN_TRANSIT seq=1 to=P1` (selon l'exécution, seq 1 à 3) ; P2 relancé ne recrée pas F2 ; 5 philosophes finissent, 0 violation (ordre d'arrivée et ordre de Lamport), un jeton par fourchette à la fin |

Le test aléatoire a trouvé deux erreurs avant toute démo, corrigées depuis : voir [../protocole-tokens.md](../protocole-tokens.md), section 7.

### Injection de pannes : test

`TokenHttpTest.thirtyPercentOfLostMessagesStillGive200MealsWithoutViolation` : 5 applications complètes avec le profil `chaos`, perte réglée à 0,3 par la vraie route `POST /admin/drop-rate?p=0.3`, 40 repas chacune, réflexion et repas de 0 à 2 ms.

| Exécution | Messages reçus | Perdus avant traitement | Réponses perdues (doublons) | Total perdu | Repas | Violations | Durée du test |
|---|---|---|---|---|---|---|---|
| 1 | 2 265 | 342 | 354 | 31 % | 200 | 0 | 28,9 s |
| 2 | 2 253 | 347 | 337 | 30 % | 200 | 0 | 26,9 s |

Sans perte, les mêmes 200 repas prennent environ 2,6 s (environ 1 000 messages de moins : chaque perte coûte un nouvel essai). Démarrage des 5 applications compris, le test dure 27 à 29 s.

Deux découvertes en écrivant ce test :

- **Un retry caché.** Les premières exécutions ne finissaient pas en 100 s : un envoi réussi sur dix prenait 1 010 à 1 030 ms, sans aucun nouvel essai visible dans les logs de Resilience4j. Cause : le `RestTemplate` utilise Apache HttpClient 5 (présent par Eureka), dont la stratégie par défaut réessaie elle-même une réponse 503 **au bout d'1 s**. Avec une réponse 504 (non réessayée par HttpClient), les envois lents tombaient à 300 ou 700 ms, exactement les attentes de `@Retry`. Correction : `disableAutomaticRetries()` sur le client HTTP du philosophe (`PhilosopherApplication`). Seul `@Retry` réessaie désormais, comme le dit la doc. Cela valait aussi avant le rendu, par exemple pendant les 503 de `TokenHttpTest` (philosophe arrêté).
- **Le circuit breaker et les pertes.** Avec les réglages normaux (circuit ouvert à 50 % d'échecs sur 6 appels, au moins 3), 30 % de pertes ouvrent le circuit d'un voisin dans environ une fenêtre sur quatre : la table passe son temps à attendre des circuits ouverts. Un réseau qui perd des messages n'est pas un voisin en panne : le profil `chaos` ([application-chaos.yml](../../philosopher-service/src/main/resources/application-chaos.yml)) ouvre le circuit à 80 % d'échecs sur 20 appels et fait 4 essais (100, 200, 400 ms).

Observation pendant le test : l'équité se dégrade par moments (un philosophe peut faire 30 repas pendant que ses voisins en font 5), puis se rétablit. Une demande retardée par des pertes n'est pas encore connue des autres, et une demande inconnue ne peut pas être prioritaire. La preuve d'absence de famine tient toujours (la demande finit par arriver), mais l'attente bornée suppose que les messages arrivent.

### Affectation LEAST_CONTENDED : débit comparé

`forks.assignment=LEAST_CONTENDED` (TOKEN seulement) : au moment d'avoir faim, le philosophe garde Fi et compte, dans sa file de demandes, combien de demandes des autres veulent chaque fourchette. Il prend la moins demandée, à égalité la plus petite. Code : [ForkAssignment.java](../../philosopher-service/src/main/java/com/philosophers/philosopher/ForkAssignment.java). Tests : `TokenProtocolTest.leastContendedAssignmentEats200MealsWithoutViolation` (200 repas, 0 violation), `PhilosopherLoopTest.forkAssignmentLeastContendedCountsTheRequestsInTheQueue` (comptage et égalités), `leastContendedNeedsTheTokenProtocol` (refus au démarrage hors TOKEN : il n'y a pas de file à lire).

Test `TokenProtocolTest.comparesThroughputOfNeighborRotatingAndLeastContended` : 5 philosophes TOKEN, réseau en mémoire, réflexion 0 à 2 ms, repas 5 à 10 ms, 3 s sans fin par affectation, après 3 s de chauffe. « Voisin de droite » : part des repas pris avec F(i+1). Cinq exécutions, 0 violation dans toutes :

| Exécution | NEIGHBOR : total (écart) | ROTATING : total (écart) | LEAST_CONTENDED : total (écart) | LEAST_CONTENDED : voisin de droite |
|---|---|---|---|---|
| 1 | 530 (0 %) | 416 (2 %) | 297 (5 %) | 41 % |
| 2 | 533 (1 %) | 401 (1 %) | 307 (3 %) | 48 % |
| 3 | 604 (1 %) | 462 (3 %) | 341 (3 %) | 38 % |
| 4 | 611 (1 %) | 431 (1 %) | 343 (6 %) | 22 % |
| 5 | 571 (1 %) | 430 (2 %) | 461 (3 %) | 46 % |

**Lecture.** LEAST_CONTENDED ne gagne pas : 297 à 461 repas contre 530 à 611 pour NEIGHBOR, en général même moins que ROTATING (401 à 462). Trois raisons probables :

- **la file ne dit que le présent.** Elle compte les demandes en attente au moment où je choisis, pas celles qui arriveront pendant que ma demande voyage. Plusieurs philosophes qui regardent des files presque identiques choisissent la même fourchette « peu demandée », qui devient la plus demandée ;
- **l'égalité au plus petit numéro** concentre les choix sur F0 et F1 quand les files sont vides ou équilibrées (fréquent au départ et en régime établi) ;
- **les paires non voisines se gênent davantage.** En NEIGHBOR, chaque fourchette est partagée par exactement deux philosophes, et deux philosophes non voisins peuvent toujours manger en parallèle. Avec des paires quelconques, une fourchette peut être voulue par trois ou quatre philosophes à la fois, et moins de repas tiennent ensemble. ROTATING, qui ne prend son voisin de droite qu'un repas sur quatre (25 %), perd déjà 20 à 30 % de débit ; LEAST_CONTENDED prend son voisin de droite 22 à 48 % du temps et perd davantage parce que ses choix se concentrent.

Ce que cette règle montrerait mieux : une table où les fourchettes ne sont pas symétriques (un philosophe beaucoup plus gourmand que les autres, par exemple). Avec cinq philosophes identiques, la règle fixe NEIGHBOR est déjà la meilleure répartition.

### Démos en conditions réelles (8 décembre 2026)

**Persistance, en local** : `./scripts/run-local.sh token --philosopher.meals=0`, puis `./scripts/token-restart-demo.sh 10` (deux fois de suite). Le script attend que P2 réfléchisse sans détenir F2, le tue par `kill -9`, affiche sa base H2, le relance 10 s plus tard avec la même ligne de commande.

```text
20:51:22 P2 arrêté (kill -KILL, pid 20844). Ses jetons juste avant : {"3":7}
Ce que sa base H2 (data/philosopher-2) a gardé :
    FORK_ID | SEQ | STATUS     | SENT_TO
    2       | 7   | IN_TRANSIT | 1
    3       | 7   | HELD       | 2
20:51:34 Repas commencés pendant l'arrêt : 2
20:51:40 P2 relancé (pid 21152). Ses jetons au redémarrage : {"3":7}
20:51:38 INFO P2 renvoie le jeton F2 à P1 (seq=7) : il était en transit à l'arrêt
20:51:38 INFO P2 redémarre avec son état sauvegardé : jetons {3=7}, 2 demande(s) en attente
Repas commencés dans les 20 s après le redémarrage : 11, violations : 0
```

Dans le log de P1 : `20:51:22 P1 reçoit le jeton F2 de P2 (seq=7)` (le jeton était parti juste avant le `kill`), puis `20:51:39 P1 : jeton F2 seq=7 déjà vu, ignoré` (le renvoi au redémarrage). Un seul jeton F2.

| Arrêt | Jetons de P2 avant | Base H2 à l'arrêt | Repas pendant l'arrêt (12 s) | Après la relance (20 s) | Violations |
|---|---|---|---|---|---|
| 1 | F3 | F2 `IN_TRANSIT` seq 7 vers P1, F3 `HELD` seq 7 | 2 | 11 repas ; un jeton par fourchette | 0 |
| 2 | aucun | F2 `IN_TRANSIT` seq 25 vers P1, F3 `IN_TRANSIT` seq 26 vers P3 | 10 | 21 repas ; F0 chez P4 (seq 41), F1 chez P1 (46), F2 chez P1 (33), F3 chez P3 (34), F4 chez P3 (39) | 0 |

Le premier arrêt bloque presque toute la table (2 repas en 12 s) : P2 détenait F3, que P3 attendait (même effet de convoi que la pause de P2, section 7 des limites). Au second, P2 ne détenait rien : les autres ont continué (10 repas). Bilan du dashboard après les deux arrêts : 114 repas, **aucune violation**.

**Persistance, dans Docker** (`MODE=token MEALS=0 docker compose up -d --build`, 78 s de build) : `/data` du conteneur appartient à l'utilisateur `app`, la base `philosopher-2.mv.db` y est. `docker compose kill philosopher-2` (SIGKILL) juste après que P2 a donné F2, 10 s d'arrêt (7 repas des autres pendant ce temps), `docker compose start philosopher-2` : P2 recharge son état depuis le volume (`jetons {}, 3 demande(s) en attente`), renvoie F2 à P1 (seq 7) et F3 à P3 (seq 8). 22 repas dans les 20 s suivantes, 45 au total, **aucune violation**.

**Injection de pannes, en local** : `./scripts/run-local.sh chaos --philosopher.meals=0`, puis `./scripts/chaos-demo.sh <perte> <latence> 30`. Réglages par défaut des philosophes (réflexion 1 à 3 s, repas 1 à 2 s).

| Perte, latence | Messages reçus en 30 s | Perdus avant traitement | Réponses perdues | Nouveaux essais | Jetons en double ignorés | Repas en 30 s | Violations |
|---|---|---|---|---|---|---|---|
| 0, 0 ms (référence) | 371 | 0 | 0 | 0 | 0 | 38 | 0 |
| 0,3, 0 ms | 505 | 89 | 72 (31 % au total) | 158 | 15 | 34 | 0 |
| 0,3, 200 ms | 380 | 45 | 50 (25 %) | 95 | 12 | 28 | 0 |

**Injection de pannes, dans Docker** : `MODE=token PROFILES=chaos MEALS=0 docker compose up -d`, puis `DOCKER=1 ./scripts/chaos-demo.sh 0.3 0 30` : 644 messages reçus, 101 perdus et 98 réponses perdues (30 %), 194 nouveaux essais, 18 jetons en double ignorés, 46 repas, **0 violation**.

Aux vitesses de la démo (repas de 1 à 2 s), 30 % de pertes ne coûtent qu'environ 10 % des repas : les nouveaux essais (100 à 700 ms) sont courts devant un repas. Le coût apparaît surtout quand les repas sont très courts (test à 0-2 ms : 23 s au lieu de 2,6 s).

**Autres vérifications** : `./scripts/run-local.sh token --forks.assignment=LEAST_CONTENDED` : 50 repas, 0 violation ; secondes fourchettes choisies par P1 à P4 : F0 17 fois sur 40 (la plus petite à égalité). `MODE=token TRANSPORT=kafka docker compose up` : 50 repas, 0 violation, les 5 philosophes en fin en 101 s.

**Mémoire Docker** : avec JPA et H2, un philosophe consomme 250 à 312 Mo (`docker stats`) au lieu de 198 à 229 Mo ; P2 relancé a atteint 300 Mo de mémoire anonyme pour une limite de 320 Mo. Les philosophes passent donc à 384 Mo, et Kafka de 640 à 576 Mo (340 Mo de mémoire anonyme mesurés, plus environ 215 Mo de cache de fichiers que le noyau peut reprendre). Somme des limites : 3 576 Mo, toujours sous 3,5 Go. Aucun conteneur tué (`OOMKilled=false`).
