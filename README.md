# Le dîner des philosophes en microservices

[![CI](https://github.com/bilal225953/dining-philosophers/actions/workflows/ci.yml/badge.svg?branch=ameliorations)](https://github.com/bilal225953/dining-philosophers/actions/workflows/ci.yml)

Projet d'école (Master Informatique). Sujet : [docs/sujet.pdf](docs/sujet.pdf). Spécification de référence : [docs/SPEC.md](docs/SPEC.md).

## État d'avancement

| Tag | Contenu | Fait |
|---|---|---|
| v1-base | Partie 1 : philosophes gâtés, moniteur, horloge de Lamport, Eureka | oui |
| v2-supervisor | Parties 2, 3.1, 3.2 : superviseur naïf, sans verrou, avec verrou | oui |
| v3-distributed | Partie 3.3 : protocole à jetons entre philosophes, sans superviseur (mode TOKEN) | oui |
| v4-kafka-docker | Transport Kafka (événements, superviseur, jetons), Dockerfiles, Docker Compose | oui |
| v5-final | Rapport (docs/rapport.pdf), préparation à l'oral, README vérifié sur un clone neuf | oui |
| v6-ameliorations | Après le rendu, branche `ameliorations` : jetons persistés (H2), injection de pannes, superviseur équitable, affectation LEAST_CONTENDED, CI GitHub Actions | oui |

La branche `main` est la version rendue. Les améliorations faites après le rendu sont sur la branche `ameliorations` (tag `v6-ameliorations`) et résumées plus bas : [Améliorations après le rendu](#améliorations-après-le-rendu).

## Démarrage rapide (vérifié sur un clone neuf)

```bash
git clone https://github.com/bilal225953/dining-philosophers.git
cd dining-philosophers
./mvnw clean verify                                   # 114 tests (branche ameliorations ; 97 sur main), environ 2 min
./scripts/run-local.sh locked                         # dashboard : http://localhost:8090, Ctrl+C pour arrêter
MODE=token TRANSPORT=kafka docker compose up --build  # Docker Desktop lancé ; 50 repas, 0 violation au bout d'environ 80 s
docker compose down -v                                # toujours, entre deux lancements avec Kafka
```

Pour les commandes `docker compose`, les conteneurs continuent de tourner après les 50 repas (les philosophes affichent « fin » sur le dashboard) : arrêter avec `Ctrl+C` puis `docker compose down -v`, ou lancer avec `up -d --build` et suivre les logs avec `docker compose logs -f philosopher-0`. Les ports 8080, 8090, 8100 à 8104, 8761 et 9092 doivent être libres. Le premier `--build` télécharge les images et compile (environ 3 minutes), les suivants prennent quelques secondes.

Rapport technique : [docs/rapport.pdf](docs/rapport.pdf) (source : [docs/rapport.md](docs/rapport.md), régénéré par `./scripts/build-rapport.sh` avec Docker). Préparation à l'oral : [docs/SOUTENANCE.md](docs/SOUTENANCE.md).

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
| monitor-service | reçoit et stocke les événements (POST /events ou topic Kafka), vérifie les fourchettes, dashboard Thymeleaf | 8090 |
| supervisor-service | attribue les fourchettes (parties 2, 3.1, 3.2 ; inutile en TOKEN) | 8080 |
| philosopher-service | un philosophe (même application lancée N fois) | 8100 + id |

### Mode SPOILED (partie 1)

Les philosophes sont gâtés : aucune fourchette n'est réellement partagée, chacun mange quand il veut.
Le moniteur détecte quand même que deux voisins mangent en même temps avec la même fourchette.
Dans ce mode, le dashboard les présente en gris comme des **chevauchements attendus (aucune ressource partagée)** : ce n'est pas une erreur, c'est le problème que les parties suivantes vont résoudre.
Dans tous les autres modes, une violation est une vraie erreur et s'affiche en rouge.

### Superviseur : modes NAIVE, UNSAFE, LOCKED (parties 2, 3.1, 3.2), et FAIR

Le superviseur (`supervisor.mode`) sait qui tient chaque fourchette. Le philosophe (`philosopher.mode`) le trouve via Eureka et l'appelle avec RestTemplate.

| Mode | Philosophe | Superviseur | Faille |
|---|---|---|---|
| NAIVE / naive | une fourchette à la fois (Fi puis F(i+1)) : `GET /forks/{id}` puis `POST /forks/{id}/take` | aucun contrôle | double attribution, interblocage, libération par un non-propriétaire |
| UNSAFE / unsafe | `POST /forks/take-pair`, réessaie si refusé | vérifie puis réserve sans verrou (`supervisor.unsafe-delay-ms` entre les deux) | double attribution sous requêtes simultanées |
| LOCKED / locked | même code que UNSAFE | `ReentrantLock` autour de "vérifier les deux, réserver les deux", `release` vérifie le propriétaire | famine résiduelle seulement (pas d'équité) |
| FAIR / fair (après le rendu) | même code que UNSAFE | comme locked, avec `ReentrantLock(true)` et une file servie dans l'ordre d'arrivée : on ne passe pas devant un philosophe arrivé avant soi qui attend une de nos fourchettes ; un philosophe qui ne redemande plus depuis `supervisor.fair-timeout-ms` sort de la file | aucune (écart de 1 à 2 %), mais débit bimodal (effet de convoi) |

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

- Java 21 (pour lancer le projet avec `./mvnw` et `run-local.sh`, et pour les tests)
- Docker Desktop (pour Kafka et pour `docker compose`). Sur Mac Apple Silicon, toutes les images utilisées existent en arm64 (`apache/kafka`, `eclipse-temurin`).
- rien d'autre : le wrapper Maven (`./mvnw`) télécharge Maven. Il n'y a ni Maven, ni Kafka, ni Docker Compose à installer à part (Compose est inclus dans Docker Desktop).

Docker Desktop : 4 Go de mémoire suffisent (Settings, Resources). Le `docker-compose.yml` complet, Kafka compris, consommait environ 2,3 à 2,5 Go (`docker stats`) pour des limites cumulées de 3,3 Go. Sur la branche `ameliorations`, JPA et H2 ajoutent 50 à 80 Mo par philosophe : limite des philosophes portée à 384 Mo, Kafka ramené à 576 Mo, limites cumulées de 3 576 Mo, environ 2,9 Go mesurés (cache de fichiers de Kafka compris).

## Lancer

```bash
./mvnw clean verify                # compile et lance les 114 tests (97 sur main)
./scripts/run-local.sh             # mode spoiled : Eureka + moniteur + 5 philosophes
./scripts/run-local.sh naive       # + superviseur naive : interblocage visible en une vingtaine de secondes
./scripts/run-local.sh unsafe      # + superviseur unsafe : violations en rouge
./scripts/run-local.sh locked      # + superviseur locked : aucune violation
./scripts/run-local.sh fair        # + superviseur équitable : file d'attente visible sur le dashboard
./scripts/run-local.sh token       # protocole à jetons, sans superviseur : aucune violation, jetons sur le dashboard
./scripts/run-local.sh token --forks.assignment=ROTATING          # le voisin change à chaque repas
./scripts/run-local.sh token --forks.assignment=LEAST_CONTENDED   # seconde fourchette la moins demandée
./scripts/run-local.sh chaos       # token + profil Spring chaos (routes /admin/latency et /admin/drop-rate)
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

Démo de la persistance des jetons (un philosophe tué puis relancé, il recharge son état depuis H2) :

```bash
./scripts/run-local.sh token --philosopher.meals=0    # terminal 1
./scripts/token-restart-demo.sh 10                    # terminal 2 : P2 tué (kill -9) juste après avoir donné F2, relancé 10 s plus tard
```

Démo d'injection de pannes (30 % des messages entre philosophes perdus pendant 30 s) :

```bash
./scripts/run-local.sh chaos --philosopher.meals=0    # terminal 1
./scripts/chaos-demo.sh 0.3 0 30                      # terminal 2 : taux de perte, latence en ms, durée en s
```

### Transport Kafka

Par défaut les services s'appellent en HTTP. Avec `philosopher.transport=KAFKA`, les mêmes échanges passent par Kafka. Le comportement du philosophe, du moniteur et du superviseur ne change pas, seul le tuyau change.

| Échange | Topic | Clé | Qui lit |
|---|---|---|---|
| événements vers le moniteur | `philosopher-events` (1 partition) | `philosopherId` | moniteur, groupe `monitor` |
| requêtes au superviseur (NAIVE, UNSAFE, LOCKED) | `fork-requests` (5 partitions) | `philosopherId` | superviseur, groupe `supervisor` |
| réponses du superviseur | `fork-replies` | `philosopherId` | chaque philosophe, groupe `philosopher-{id}-replies` ; corrélation par `requestId` |
| messages du protocole TOKEN | `philosopher-{id}-inbox` | id de l'expéditeur | philosophe `id`, groupe `philosopher-{id}` |

Les messages sont du JSON (Spring Kafka : `KafkaTemplate`, `@KafkaListener`). Les horloges de Lamport sont dans les messages comme en HTTP. Une différence : un événement envoyé en Kafka n'a pas de réponse, donc le philosophe ne fusionne pas l'horloge du moniteur (sans conséquence : l'ordre de Lamport vient du superviseur ou des jetons).

Les propriétés `monitor.transport`, `supervisor.transport` et `philosopher.transport` valent `HTTP` (défaut) ou `KAFKA`. Les routes HTTP restent actives dans les deux cas.

Lancer en local avec Kafka dans Docker :

```bash
docker compose -f docker-compose.kafka.yml up -d     # Kafka seul (KRaft), sur localhost:9092
./scripts/run-local.sh token kafka                   # ou : locked kafka, unsafe kafka, naive kafka
docker compose -f docker-compose.kafka.yml down      # à la fin
```

Au lancement, `run-local.sh ... kafka` supprime les topics du projet : Kafka garde les messages, et ceux d'un lancement précédent (jetons en vol, requêtes) fausseraient un nouveau lancement dont l'état repart de zéro.

Expériences et explications : [docs/results/kafka.md](docs/results/kafka.md).

### Tout dans Docker (docker compose)

```bash
docker compose up --build                            # MODE=locked, TRANSPORT=http
MODE=token TRANSPORT=kafka docker compose up --build
MODE=locked TRANSPORT=kafka MEALS=0 docker compose up -d --build   # MEALS=0 : les philosophes ne s'arrêtent jamais
docker compose down -v                               # arrête tout et supprime les données de Kafka
```

| Variable | Valeurs | Défaut |
|---|---|---|
| `MODE` | `spoiled`, `naive`, `unsafe`, `locked`, `fair`, `token` | `locked` |
| `TRANSPORT` | `http`, `kafka` | `http` |
| `MEALS` | repas par philosophe (0 = infini) | 10 |
| `NAIVE_PAUSE_MS` | mode naive : pause entre les deux fourchettes (1500 rend l'interblocage visible) | 0 |
| `ASSIGNMENT` | `NEIGHBOR`, `ROTATING`, `LEAST_CONTENDED` (TOKEN seulement) | `NEIGHBOR` |
| `PROFILES` | profils Spring des philosophes, par exemple `chaos` | aucun |

En TOKEN, chaque philosophe garde sa base H2 sur un volume (`philosopher-0-data` à `philosopher-4-data`) : `docker compose stop philosopher-2` puis `docker compose start philosopher-2` le relance avec son état. Démo chaos dans Docker : `MODE=token PROFILES=chaos MEALS=0 docker compose up -d --build`, puis `DOCKER=1 ./scripts/chaos-demo.sh`.

Le premier `--build` prend environ 3 minutes (compilation Maven dans Docker et téléchargement des images), les suivants quelques secondes grâce au cache. Les conteneurs : `kafka`, `eureka`, `monitor`, `supervisor` (inactif en `spoiled` et `token`) et `philosopher-0` à `philosopher-4`. Dashboard : http://localhost:8090, Eureka : http://localhost:8761.

Mémoire : chaque conteneur a un `mem_limit` et une JVM avec `-Xmx160m` (variable `HEAP` pour changer). Mesures (`docker stats`, régime établi) : voir [docs/results/kafka.md](docs/results/kafka.md). Si un conteneur est tué par manque de mémoire : `docker inspect -f '{{.State.OOMKilled}}' <nom>`.

Entre deux lancements avec Kafka, faire `docker compose down -v` : sinon Kafka garde les messages (jetons, requêtes) du lancement précédent alors que les philosophes repartent de zéro.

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
| `philosopher.mode` | SPOILED | SPOILED, NAIVE, UNSAFE, LOCKED, FAIR, TOKEN |
| `philosopher.poll-ms` | 100 | pause entre deux demandes refusées par le superviseur |
| `philosopher.naive-pause-ms` | 0 | NAIVE : pause entre la 1re et la 2e fourchette |
| `philosopher.unavailable-wait-ms` | 2000 | superviseur injoignable : attente du fallback avant de réessayer ; TOKEN : attente avant de renvoyer un message à un voisin injoignable |
| `philosopher.connect-timeout-ms` / `read-timeout-ms` | 2000 / 3000 | délais du `RestTemplate` (superviseur, moniteur, autres philosophes) |
| `forks.assignment` | NEIGHBOR | NEIGHBOR : Fi et F(i+1) ; ROTATING : le voisin change à chaque repas ; LEAST_CONTENDED (TOKEN) : Fi et la fourchette la moins demandée dans la file de demandes (égalité : plus petit numéro) |
| `philosopher.data-dir` | ./data | TOKEN : dossier de la base H2 du philosophe (`philosopher-N.mv.db`), effacé par `run-local.sh` à chaque lancement |
| `spring.profiles.active=chaos` | | ajoute `POST /admin/latency?ms=…`, `POST /admin/drop-rate?p=…` et `GET /admin/chaos` (sans ce profil, ces routes répondent 404) |

Superviseur (`supervisor-service/src/main/resources/application.yml`) : `supervisor.mode` (naive, unsafe, locked, fair ; défaut locked), `supervisor.count` (5), `supervisor.unsafe-delay-ms` (200), `supervisor.fair-timeout-ms` (3000), `supervisor.transport` (HTTP ou KAFKA), `supervisor.kafka-concurrency` (5). Moniteur : `monitor.transport` (HTTP ou KAFKA), `monitor.kafka-group` (monitor). Adresse de Kafka : variable `KAFKA_BOOTSTRAP` (défaut `localhost:9092`).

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
- `ForkServiceTest` et `SupervisorApplicationTests` : règles du superviseur dans chaque mode, horloge de Lamport, API REST ; mode fair : pas de dépassement d'un philosophe en file, philosophes sans fourchette commune servis en parallèle, philosophe silencieux retiré de la file.
- `SupervisorModesTest` : tests `demonstrates*` des failles naive et unsafe, corrections par locked, mesure de la famine résiduelle.
- `LamportCausalityTest` : "A rend" précède toujours "B prend" dans l'ordre de Lamport, 200 repas sans chevauchement.
- `SupervisorResilienceTest` : retry, fallback, circuit ouvert puis refermé.
- `TokenNodeTest` (Mockito) : règle d'attribution, cession au plus ancien, refus de céder pendant un repas, ts conservé, doublons de `requestId` et de `seq` ignorés, fusion de Lamport.
- `TokenProtocolTest` : 5 philosophes TOKEN affamés, 200 repas sans violation ni interblocage (réseau en mémoire qui réordonne les messages) ; cas N = 3 pas à pas ; ROTATING et LEAST_CONTENDED (200 repas chacun) ; équité comparée à LOCKED ; débit des trois affectations.
- `TokenPersistenceTest` : arrêts brutaux et redémarrages au hasard (300 exécutions de 400 étapes, files FIFO par paire) ; avec la base, jamais deux jetons pour une fourchette, aucune violation, aucun jeton perdu ; contre-épreuve sans la base : jetons dupliqués et violations.
- `TokenHttpTest` : 5 applications philosophe complètes en HTTP réel, 200 repas sans violation ; un philosophe lent puis arrêté puis revenu (retry, circuit par voisin, fallback, reprise) ; P2 arrêté juste après avoir donné F2 puis relancé sur son fichier H2 ; profil chaos avec 30 % de messages perdus, 200 repas, 0 violation.
- `FairnessComparisonTest` : écart de repas entre philosophes en LOCKED, FAIR et TOKEN, mêmes réglages.
- `TokenDashboardTest` : jetons et demandes affichés par le dashboard.
- `KafkaMessagesTest` : sérialisation JSON de chaque message (événement, requête et réponse du superviseur, demande, jeton, libération), horloge de Lamport conservée.
- `KafkaClientsTest` (Mockito sur `KafkaTemplate`) : topic et clé de chaque envoi, corrélation par `requestId`, une commande par opération, Kafka injoignable, message republié après un refus, listener des jetons.
- `ForkKafkaListenerTest` et `EventKafkaListenerTest` : les listeners du superviseur et du moniteur appliquent les mêmes règles qu'en HTTP.
- `EventKafkaIntegrationTest` (Kafka embarqué, `@EmbeddedKafka`) : moniteur complet, événements reçus, doublon ignoré, événements envoyés pendant que le moniteur est arrêté et consommés à sa reprise.
- `TokenKafkaTest` et `LockedKafkaTest` (Kafka embarqué) : 5 philosophes complets, transport KAFKA, 200 repas sans violation ni interblocage, en TOKEN puis avec le vrai superviseur en LOCKED.

Pas de Testcontainers : les tests Kafka lancent un broker dans la JVM du test, sans Docker.
Les tests de failles utilisent les vraies stratégies du philosophe et le vrai `ForkService`, appelés en mémoire. Ils ont tous un timeout : un interblocage ne bloque jamais la suite.

## Améliorations après le rendu

Branche `ameliorations` (la branche `main` reste la version rendue), tag `v6-ameliorations`. Détails et mesures : [docs/rapport.md](docs/rapport.md), section « Améliorations après le rendu ».

| Amélioration | Ce qui change | Où le voir |
|---|---|---|
| Persistance des jetons (TOKEN) | chaque philosophe sauvegarde ses jetons, leurs `seq`, l'état `IN_TRANSIT` et les demandes en attente dans H2 sur fichier (Spring Data JPA), **avant** chaque envoi de jeton et avant de confirmer une réception ; au démarrage il recharge cet état au lieu de recréer son jeton | `TokenStore`, `JpaTokenStore`, `TokenNode` ; `./scripts/token-restart-demo.sh` ; [protocole-tokens.md](docs/protocole-tokens.md) |
| Injection de pannes | profil Spring `chaos` : `POST /admin/latency?ms=…`, `POST /admin/drop-rate?p=…` sur chaque philosophe ; une perte supprime soit le message, soit la réponse (doublon) | `Chaos`, `ChaosController` ; `./scripts/chaos-demo.sh` |
| Superviseur équitable | `supervisor.mode=fair`, `philosopher.mode=FAIR` : `ReentrantLock(true)` et file servie dans l'ordre d'arrivée | [results/parties-2-3.md](docs/results/parties-2-3.md) |
| Affectation LEAST_CONTENDED | `forks.assignment=LEAST_CONTENDED` (TOKEN) : Fi et la seconde fourchette la moins demandée dans la file | [results/partie-3-3.md](docs/results/partie-3-3.md) |
| Intégration continue | `.github/workflows/ci.yml` : `./mvnw verify` sur Java 21 à chaque push (badge en haut de cette page) | onglet Actions du dépôt GitHub |

## Notes

- En HTTP, si un événement n'arrive pas au moniteur (moniteur arrêté ou injoignable), le philosophe continue et l'événement est perdu. En Kafka il reste dans le topic et le moniteur le lit à sa reprise (voir [docs/results/kafka.md](docs/results/kafka.md)). Le moniteur garde ses données dans H2 en mémoire : redémarré, il ne connaît que les événements lus depuis son dernier offset validé.
- En Kafka, le topic `philosopher-events` a une seule partition : Kafka n'ordonne que dans une partition, et le vérificateur a besoin de voir "DONE de P1" avant "EATING de P2". Avec plusieurs partitions il affiche de fausses violations (mesuré dans kafka.md).
- Un événement renvoyé avec le même `requestId` est ignoré par le moniteur.
- Le superviseur garde l'état des fourchettes en mémoire : s'il redémarre, il oublie qui tenait quoi (voir la section résilience de [docs/results/parties-2-3.md](docs/results/parties-2-3.md)).
- En TOKEN, si un philosophe qui détient un jeton s'arrête pour de bon (sans jamais redémarrer), le jeton est perdu et ses voisins attendent pour toujours. Un arrêt temporaire (processus suspendu, réseau coupé) est sans danger : les messages attendent dans les files d'envoi. Sur la branche `ameliorations`, un philosophe tué puis relancé recharge ses jetons depuis H2 : plus de jeton dupliqué au redémarrage. Voir les limites dans [docs/protocole-tokens.md](docs/protocole-tokens.md).
