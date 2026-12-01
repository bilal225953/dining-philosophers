# Le dîner des philosophes en microservices

Projet d'école (Master Informatique). Sujet : [docs/sujet.pdf](docs/sujet.pdf). Spécification de référence : [docs/SPEC.md](docs/SPEC.md).

## État d'avancement

| Tag | Contenu | Fait |
|---|---|---|
| v1-base | Partie 1 : philosophes gâtés, moniteur, horloge de Lamport, Eureka | oui |
| v2-supervisor | Parties 2, 3.1, 3.2 : superviseur naïf, sans verrou, avec verrou | oui |
| v3-distributed | Partie 3.3 : protocole à jetons entre philosophes, sans superviseur (mode TOKEN) | oui |
| v4-kafka-docker | Kafka, Docker, Docker Compose | non |
| v5-final | Tests, résilience, rapport | non |

## Architecture (parties 1 à 3.2 ; le mode TOKEN est décrit plus bas)

```
                      supervisor-service (8080) : qui tient chaque fourchette
                              ^   modes naive, unsafe, locked
  /forks/{id}, take, release, |   (requêtes et réponses portent l'horloge de Lamport)
  take-pair, release-pair     |
                              |                         GET /forks (état pour le dashboard)
 philosopher-service (x5, ports 8100 à 8104) -------------------------+
        |  POST /events (HUNGRY, EATING, DONE, FINISHED + horloge de Lamport + mode)
        v                                                             v
 monitor-service (8090) : H2, vérificateur, dashboard  <--------------+
        ^
        |  les adresses sont trouvées via Eureka (discovery-server, 8761)
```

| Module | Rôle | Port |
|---|---|---|
| common | `PhilosopherEvent`, `EventType`, `LamportClock`, `ForkRequest`, `ForkReply`, `SupervisorState`, messages du protocole à jetons (`RequestMessage`, `TokenMessage`, `ReleaseMessage`, `TokenNodeState`) | |
| discovery-server | Eureka | 8761 |
| monitor-service | reçoit et stocke les événements, vérifie les fourchettes, dashboard Thymeleaf | 8090 |
| supervisor-service | attribue les fourchettes (parties 2, 3.1, 3.2 ; inutile en TOKEN) | 8080 |
| philosopher-service | un philosophe (même application lancée N fois) | 8100 + id |

### Mode SPOILED (partie 1)

Les philosophes sont gâtés : aucune fourchette n'est réellement partagée, chacun mange quand il veut.
Le moniteur détecte quand même que deux voisins mangent en même temps avec la même fourchette.
Dans ce mode, le dashboard les présente en gris comme des **chevauchements attendus (aucune ressource partagée)** : ce n'est pas une erreur, c'est le problème que les parties suivantes vont résoudre.
Dans tous les autres modes, une violation est une vraie erreur et s'affiche en rouge.

### Superviseur : modes NAIVE, UNSAFE, LOCKED (parties 2, 3.1, 3.2)

Le superviseur (`supervisor.mode`) sait qui tient chaque fourchette. Le philosophe (`philosopher.mode`) le trouve via Eureka et l'appelle avec RestTemplate.

| Mode | Philosophe | Superviseur | Faille |
|---|---|---|---|
| NAIVE / naive | une fourchette à la fois (Fi puis F(i+1)) : `GET /forks/{id}` puis `POST /forks/{id}/take` | aucun contrôle | double attribution, interblocage, libération par un non-propriétaire |
| UNSAFE / unsafe | `POST /forks/take-pair`, réessaie si refusé | vérifie puis réserve sans verrou (`supervisor.unsafe-delay-ms` entre les deux) | double attribution sous requêtes simultanées |
| LOCKED / locked | même code que UNSAFE | `ReentrantLock` autour de "vérifier les deux, réserver les deux", `release` vérifie le propriétaire | famine résiduelle seulement (pas d'équité) |

Autres routes : `GET /forks` (mode, propriétaire de chaque fourchette, ordre de service), `POST /forks/release-pair`, `POST /finished`.
Quand tous les philosophes ont fini, le superviseur écrit dans son log l'ordre dans lequel ils ont été servis.

Le dashboard affiche le mode actif, la table des fourchettes du superviseur, les fourchettes tenues par chaque philosophe, et un bandeau rouge en cas d'interblocage (tous affamés, chacun avec une seule fourchette).

Résultats détaillés, tests associés et explications : [docs/results/parties-2-3.md](docs/results/parties-2-3.md).

### Mode TOKEN : protocole à jetons, sans superviseur (partie 3.3)

```
 philosopher-service P0 <---- POST /protocol/request (diffusée à tous)  ----> P1, P2, P3, P4
                        <---- POST /protocol/token   (au bénéficiaire)  ---->
                        <---- POST /protocol/release (diffusé à tous)   ---->
        |  POST /events                     GET /protocol/state (jetons, demande, file)
        v                                                  |
 monitor-service (8090) <----------------------------------+      adresses : Eureka (metadata philosopherId)
```

- Chaque fourchette a un jeton unique ; au départ Pi détient le jeton de Fi.
- Pour manger, Pi diffuse une demande avec un ticket de Lamport `ts`. Chacun range les demandes dans une file triée par `(ts, philosopherId)`.
- Règle unique : un jeton qui ne sert pas à un repas en cours va à la demande la plus prioritaire qui en a besoin. Un philosophe qui mange ne cède jamais ; un philosophe affamé cède à une demande plus ancienne (pas d'interblocage) ; une demande garde son ticket jusqu'au repas (pas de famine).
- En fin de repas, Pi diffuse un `release`.
- `requestId` rend les demandes idempotentes, `seq` (+1 par transfert) fait ignorer un jeton dupliqué. Chaque message reçu fusionne l'horloge de Lamport.
- `TokenNode` : les contrôleurs déposent les messages dans une `BlockingQueue`, un seul thread modifie l'état. `HttpOutbox` : une file et un thread d'envoi par voisin. `PeerClient` : `RestTemplate` avec délais, `@Retry`, `@CircuitBreaker` par voisin (`peer-0`, ...), fallback qui remet le message en file.
- Dashboard : pour chaque fourchette, qui détient le jeton (ou "en transit"), et pour chaque philosophe, ses jetons et sa demande en cours avec son ticket.

Explication complète (exemple N = 3, diagramme de séquence, preuves, traces, limites) : [docs/protocole-tokens.md](docs/protocole-tokens.md). Mesures : [docs/results/partie-3-3.md](docs/results/partie-3-3.md).

### Horloge de Lamport

- événement local : `horloge = horloge + 1` (`LamportClock.tick()`) ;
- réception d'un message : `horloge = max(horloge, reçu) + 1` (`LamportClock.receive()`).

Un philosophe incrémente son horloge à chaque événement envoyé. Le moniteur répond avec son horloge, que le philosophe fusionne dans la sienne. Le dashboard trie les événements par `(lamport, philosopherId)`.

Avec le superviseur, chaque requête porte l'horloge du philosophe. Le superviseur fait `max + 1`, puis répond avec son horloge lue après l'opération, que le philosophe fusionne (`max + 1`). Ainsi "A rend la fourchette" précède toujours "B prend la fourchette" dans l'ordre du moniteur (vérifié par `LamportCausalityTest`).

### Boucle du philosophe

Réfléchit, `HUNGRY`, `strategy.acquire`, `EATING`, mange, `DONE`, `strategy.release`, et recommence. Après `philosopher.meals` repas il envoie `FINISHED`.
`DONE` part avant `release` pour que le moniteur ne voie pas une fausse violation.
Le comportement par mode est dans l'interface `ForkStrategy` (pattern Strategy) : `SpoiledForkStrategy`, `NaiveForkStrategy`, `PairForkStrategy` (UNSAFE et LOCKED). `ForkStrategyConfig` choisit selon `philosopher.mode`.

### Résilience des appels au superviseur

`SupervisorClient` utilise Resilience4j (`@Retry` avec backoff exponentiel, `@CircuitBreaker`, et un fallback qui fait patienter le philosophe avant que la stratégie réessaie). Les essais et les changements d'état du circuit sont écrits dans le log du philosophe.

## Prérequis

- Java 21
- rien d'autre : le wrapper Maven (`./mvnw`) télécharge Maven

## Lancer

```bash
./mvnw verify                      # compile et lance tous les tests
./scripts/run-local.sh             # mode spoiled : Eureka + moniteur + 5 philosophes
./scripts/run-local.sh naive       # + superviseur naive : interblocage visible en une vingtaine de secondes
./scripts/run-local.sh unsafe      # + superviseur unsafe : violations en rouge
./scripts/run-local.sh locked      # + superviseur locked : aucune violation
./scripts/run-local.sh token       # protocole à jetons, sans superviseur : aucune violation, jetons sur le dashboard
./scripts/run-local.sh token --forks.assignment=ROTATING   # le voisin change à chaque repas
```

Le mode `naive` lance un scénario d'interblocage : chaque philosophe attend 1,5 s entre sa première et sa seconde fourchette, donc tous finissent par tenir une seule fourchette. Le dashboard l'affiche en rouge. Pour naive sans cette pause : `./scripts/run-local.sh naive --philosopher.naive-pause-ms=0`.

Démo de résilience, dans deux terminaux :

```bash
./scripts/run-local.sh locked --philosopher.meals=0   # terminal 1
./scripts/resilience-demo.sh 30                        # terminal 2 : superviseur arrêté 30 s puis relancé
```

Démo de résilience en mode TOKEN (un philosophe suspendu puis relancé, son état est conservé) :

```bash
./scripts/run-local.sh token --philosopher.meals=0    # terminal 1
./scripts/token-pause-demo.sh 20                      # terminal 2 : P2 suspendu 20 s (SIGSTOP) puis relancé (SIGCONT)
```

Puis ouvrir :

- dashboard : http://localhost:8090 (rafraîchi chaque seconde)
- Eureka : http://localhost:8761

Les logs sont dans `logs/` (par exemple `tail -f logs/philosopher-0.log`). `Ctrl+C` arrête tout.
Des options peuvent être passées aux philosophes après le mode, par exemple `./scripts/run-local.sh locked --philosopher.meals=3`.
Superviseur : http://localhost:8080/forks (état JSON). En TOKEN : http://localhost:8100/protocol/state (état JSON de P0, idem 8101 à 8104).

### Configuration d'un philosophe

Dans [philosopher-service/src/main/resources/application.yml](philosopher-service/src/main/resources/application.yml), modifiable en ligne de commande :

| Propriété | Défaut | Rôle |
|---|---|---|
| `philosopher.id` | 0 | numéro du philosophe (et port = 8100 + id, à passer avec `--server.port`) |
| `philosopher.count` | 5 | nombre de philosophes N |
| `philosopher.meals` | 10 | repas avant la fin (0 = infini) |
| `philosopher.think-ms.min/max` | 1000 / 3000 | durée de réflexion aléatoire |
| `philosopher.eat-ms.min/max` | 1000 / 2000 | durée de repas aléatoire |
| `philosopher.mode` | SPOILED | SPOILED, NAIVE, UNSAFE, LOCKED, TOKEN |
| `philosopher.poll-ms` | 100 | pause entre deux demandes refusées par le superviseur |
| `philosopher.naive-pause-ms` | 0 | NAIVE : pause entre la 1re et la 2e fourchette |
| `philosopher.unavailable-wait-ms` | 2000 | superviseur injoignable : attente du fallback avant de réessayer ; TOKEN : attente avant de renvoyer un message à un voisin injoignable |
| `philosopher.connect-timeout-ms` / `read-timeout-ms` | 2000 / 3000 | délais du `RestTemplate` (superviseur, moniteur, autres philosophes) |
| `forks.assignment` | NEIGHBOR | NEIGHBOR : Fi et F(i+1) ; ROTATING : le voisin change à chaque repas |

Superviseur (`supervisor-service/src/main/resources/application.yml`) : `supervisor.mode` (naive, unsafe, locked ; défaut locked), `supervisor.count` (5), `supervisor.unsafe-delay-ms` (200).

Le moniteur et le superviseur produisent un jar exécutable avec le suffixe `-exec` (par exemple `supervisor-service-1.0.0-SNAPSHOT-exec.jar`). Leur jar normal sert de dépendance aux tests du philosophe.

Lancer un philosophe à la main (après avoir lancé Eureka et le moniteur) :

```bash
java -jar philosopher-service/target/philosopher-service-1.0.0-SNAPSHOT.jar --philosopher.id=2 --server.port=8102
```

## Tests

- `LamportClockTest` : règles de l'horloge, y compris en concurrence.
- `PhilosopherLoopTest` : boucle du philosophe avec un faux moniteur (Mockito), ordre des événements, attribution des fourchettes.
- `ForkConflictVerifierTest` et `MonitorApplicationTests` : vérificateur, réception d'événements, affichage neutre en SPOILED et rouge sinon.
- `DeadlockDetectionTest` : détection de l'interblocage sur le dashboard.
- `ForkServiceTest` et `SupervisorApplicationTests` : règles du superviseur dans chaque mode, horloge de Lamport, API REST.
- `SupervisorModesTest` : tests `demonstrates*` des failles naive et unsafe, corrections par locked, mesure de la famine résiduelle.
- `LamportCausalityTest` : "A rend" précède toujours "B prend" dans l'ordre de Lamport, 200 repas sans chevauchement.
- `SupervisorResilienceTest` : retry, fallback, circuit ouvert puis refermé.
- `TokenNodeTest` (Mockito) : règle d'attribution, cession au plus ancien, refus de céder pendant un repas, ts conservé, doublons de `requestId` et de `seq` ignorés, fusion de Lamport.
- `TokenProtocolTest` : 5 philosophes TOKEN affamés, 200 repas sans violation ni interblocage (réseau en mémoire qui réordonne les messages) ; cas N = 3 pas à pas ; ROTATING ; équité comparée à LOCKED.
- `TokenHttpTest` : 5 applications philosophe complètes en HTTP réel, 200 repas sans violation ; un philosophe lent puis arrêté puis revenu (retry, circuit par voisin, fallback, reprise).
- `TokenDashboardTest` : jetons et demandes affichés par le dashboard.

Les tests de failles utilisent les vraies stratégies du philosophe et le vrai `ForkService`, appelés en mémoire. Ils ont tous un timeout : un interblocage ne bloque jamais la suite.

## Notes

- Si un événement n'arrive pas au moniteur (moniteur arrêté ou injoignable), le philosophe continue et l'événement est perdu. Le dashboard est alors incomplet, sans autre conséquence en partie 1.
- Un événement renvoyé avec le même `requestId` est ignoré par le moniteur.
- Le superviseur garde l'état des fourchettes en mémoire : s'il redémarre, il oublie qui tenait quoi (voir la section résilience de [docs/results/parties-2-3.md](docs/results/parties-2-3.md)).
- En TOKEN, si un philosophe qui détient un jeton s'arrête pour de bon, le jeton est perdu et ses voisins attendent pour toujours. Un arrêt temporaire (processus suspendu, réseau coupé) est sans danger : les messages attendent dans les files d'envoi. Voir les limites dans [docs/protocole-tokens.md](docs/protocole-tokens.md).
