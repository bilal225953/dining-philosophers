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
