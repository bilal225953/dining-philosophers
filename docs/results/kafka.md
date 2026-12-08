# Kafka et Docker : expériences et explications (session 3)

Mesures faites le 1er décembre 2026 sur un Mac Apple Silicon (arm64), Docker Desktop limité à 3,8 Go, Kafka 3.9 (`apache/kafka:3.9.1`, KRaft, une seule instance), Spring Kafka 3.3. Toutes les durées viennent des commandes indiquées, que l'on peut rejouer.

## 1. Ce qui passe par Kafka

| Échange | Topic | Partitions | Clé | Consommateur (groupe) |
|---|---|---|---|---|
| événements vers le moniteur | `philosopher-events` | 1 | `philosopherId` | moniteur (`monitor`) |
| requêtes au superviseur | `fork-requests` | 5 | `philosopherId` | superviseur (`supervisor`), 5 threads |
| réponses du superviseur | `fork-replies` | 1 | `philosopherId` | chaque philosophe (`philosopher-{id}-replies`) |
| messages TOKEN | `philosopher-{id}-inbox` | 1 | id de l'expéditeur | philosophe `id` (`philosopher-{id}`) |

Choix de réalisation :

- **Pas de réponse en Kafka.** En HTTP, le moniteur répond avec son horloge de Lamport et le philosophe la fusionne. En Kafka l'événement part sans réponse (`KafkaMonitorClient.send` renvoie -1, comme quand le moniteur est injoignable). Les horloges restent cohérentes parce que l'ordre causal vient du superviseur (réponses) ou des jetons (messages TOKEN), qui portent leur horloge dans le message comme en HTTP.
- **Requête et réponse avec le superviseur.** Il n'y a pas d'URL pour dire "take-pair" : l'opération est dans le message (`ForkCommand`, avec un `requestId`). Le superviseur répond sur `fork-replies` (`ForkReplyMessage`, même `requestId`). Tous les philosophes lisent ce topic (un groupe chacun, sinon une réponse serait distribuée au mauvais philosophe) et chacun ne garde que le `requestId` qu'il attend dans une table `requestId -> CompletableFuture`.
- **Pas de retry sur les requêtes au superviseur.** Si le superviseur est arrêté, la requête reste dans le topic et le philosophe attend. Renvoyer la requête serait faux : le superviseur l'exécuterait deux fois, et le second `take-pair` du même philosophe serait refusé pour toujours (les fourchettes sont déjà à lui).
- **Cinq partitions pour `fork-requests`, cinq threads.** Le superviseur HTTP traite les requêtes en parallèle (threads de Tomcat). Un seul thread Kafka cacherait la faille du mode UNSAFE (jamais de requêtes simultanées). Les requêtes d'un même philosophe ont la même clé, donc la même partition, donc restent dans l'ordre.
- **Une seule partition pour `philosopher-events`**, voir l'expérience 3.
- **JSON et type.** `JsonSerializer` met le type Java dans un en-tête Kafka (`__TypeId__`), ce qui permet de relire un `ProtocolMessage` comme `RequestMessage`, `TokenMessage` ou `ReleaseMessage` (`KafkaMessagesTest`). `ErrorHandlingDeserializer` évite qu'un message illisible bloque le consommateur.
- **`auto.offset.reset=earliest`.** Un groupe qui démarre lit ce qui l'attend déjà. Avec `latest`, un philosophe qui démarre après son voisin raterait sa première demande.

Au passage, le moniteur n'attend plus Eureka en Kafka (`waitForMonitor`, `waitForPeers` et `waitForSupervisor` ne font rien) : les messages patientent dans les topics, donc l'ordre de démarrage n'a plus d'importance.

## 2. Expérience : arrêt du moniteur pendant que les philosophes mangent

Montage : `MODE=token TRANSPORT=kafka MEALS=0 docker compose up -d` (les philosophes ne s'arrêtent jamais), laisser tourner quelques minutes, puis :

```bash
docker stop dining-philosophers-monitor-1     # 19:30:57
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group monitor
docker start dining-philosophers-monitor-1
```

| Moment | Offset validé du groupe `monitor` | Fin du topic | Retard (lag) |
|---|---|---|---|
| au moment de l'arrêt | 506 | 529 | 23 |
| 40 s après l'arrêt | 506 | 662 | **156** |
| 12 s après le redémarrage | 716 | 716 | **0** |

Les philosophes ont continué à manger pendant l'arrêt (la fin du topic avance de 529 à 662) : leurs envois vont à Kafka, pas au moniteur. Au redémarrage, le moniteur a repris à l'offset 506 et lu les 210 événements manquants en quelques secondes. Vérification en relisant la même plage dans le topic :

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic philosopher-events --partition 0 --offset 506 --max-messages 210
```

Cette plage contient 71 `EATING` et 70 `DONE`. Le dashboard du moniteur redémarré affichait 72 repas commencés quelques instants après (un événement de plus était arrivé entre-temps) : tout ce qui a été publié pendant l'arrêt a été consommé, rien n'est perdu.

À savoir : le moniteur garde ses données dans **H2 en mémoire**. Redémarré, il a oublié les 506 premiers événements, qu'il avait pourtant lus avant l'arrêt. Kafka ne perd rien, mais l'affichage ne repart que de l'offset validé. Pour tout retrouver il faudrait une base sur disque, ou un nouveau groupe (`monitor.kafka-group=autre`) qui relit le topic depuis le début (expérience 4).

Comparaison avec HTTP : `MonitorClient` reçoit une erreur, écrit "événement perdu", et le dashboard reste incomplet pour toujours. C'est la note du README : "l'événement est perdu".

## 3. Expérience : arrêt puis reprise d'un philosophe en TOKEN

TOKEN avec Kafka, P2 suspendu avec `docker pause` (équivalent du SIGSTOP de `scripts/token-pause-demo.sh` : le processus garde son état en mémoire), puis `docker unpause` :

```text
19:32:20  avant    boîte aux lettres de P2 : offset 522, fin 522, retard 0   95 repas commencés
19:32:21  P2 en pause
19:32:44  après 23 s de pause   offset 522, fin 528, retard 6   96 repas commencés (+1 en 23 s)
19:32:44  P2 repris, 6 s plus tard : offset 543, fin 543, retard 0   106 repas commencés (+10)
```

Les voisins ont continué à publier des demandes et des jetons dans `philosopher-2-inbox` : 6 messages en attente pendant la pause, lus dans l'ordre dès la reprise. Les logs des voisins ne contiennent aucun avertissement de type "injoignable", aucun retry, aucun circuit ouvert.

| | HTTP (`PeerClient`, `HttpOutbox`) | Kafka (`KafkaOutbox`, `TokenInboxListener`) |
|---|---|---|
| Où attend le message ? | dans la file en mémoire de l'expéditeur (une file par voisin) | dans le topic Kafka, sur disque, côté broker |
| Qui détecte la panne ? | l'expéditeur : délai de lecture dépassé, 3 essais, puis fallback | personne : l'expéditeur publie et continue |
| Circuit breaker | un circuit par voisin : `peer-2` OPEN pendant la pause, HALF_OPEN puis CLOSED 6 s après la reprise | inutile, aucune panne côté expéditeur |
| Retry | oui, 200 ms puis 400 ms, puis remise en file toutes les 2 s | non, Kafka garde le message |
| Si l'expéditeur s'arrête aussi | le message en mémoire est perdu | le message est déjà dans le topic |
| Doublons | possibles (retry après un délai dépassé) | possibles aussi (au moins une livraison) : `requestId` et `seq` les éliminent dans les deux cas |
| Mesure | 20 s de pause : 1 repas pendant la pause, 147 dans les 30 s après (docs/results/partie-3-3.md) | 23 s de pause : 1 repas pendant la pause, 10 dans les 6 s après |

Limites, valables en HTTP et en Kafka :

- Kafka garde les **messages**, pas l'**état**. L'état du `TokenNode` (jetons détenus, file des demandes) est en mémoire. `docker pause` le conserve ; `docker stop` suivi de `docker start` le remet à zéro : le philosophe croit à nouveau détenir son jeton initial alors qu'il l'a peut-être cédé, et le jeton qu'il détenait est perdu. C'est la limite déjà documentée ("le crash du détenteur d'un jeton fait perdre ce jeton"), Kafka ne la supprime pas. *Corrigé après le rendu (branche `ameliorations`) : l'état est sauvegardé dans H2 sur un volume Docker et rechargé au démarrage, voir [protocole-tokens.md](../protocole-tokens.md).*
- Le message est retiré de la file de Kafka (offset validé) dès qu'il est déposé dans la file mémoire du `TokenNode`. Un crash entre les deux le perd. *Corrigé après le rendu : le listener attend que le message soit traité et l'état sauvegardé avant de rendre la main, l'offset n'est validé qu'après.*
- Pour la même raison, Kafka garde aussi les messages d'un lancement précédent : `run-local.sh ... kafka` supprime les topics au démarrage, et on utilise `docker compose down -v` entre deux lancements.
- Non mesuré ici : une pause plus longue que `session.timeout.ms` (45 s par défaut) fait sortir le consommateur du groupe. Il rejoint à la reprise et repart de l'offset validé, d'après la documentation de Kafka.

## 4. Expérience : groupes de consommateurs

Un second moniteur (`monitor-2`) lancé sur le réseau de Compose, avec `MONITOR_KAFKA_GROUP` au choix :

```bash
docker run -d --name monitor-2 --network dining-philosophers_default --memory 400m -p 8091:8090 \
    -e JAVA_OPTS="-Xmx160m" -e EUREKA_URL=http://eureka:8761/eureka -e KAFKA_BOOTSTRAP=kafka:19092 \
    -e MONITOR_TRANSPORT=kafka -e MONITOR_KAFKA_GROUP=monitor dining-philosophers/monitor-service
```

**a) Même groupe `monitor`, topic à une partition.** Une partition ne peut être lue que par un seul consommateur du groupe. Au démarrage de `monitor-2`, Kafka a fait un rééquilibrage (rebalance) et a donné `philosopher-events-0` au nouveau venu ; l'ancien est resté sans partition :

| Moniteur | Repas affichés au 1er relevé (30 s après le démarrage de monitor-2) | Au 2e relevé (1 minute plus tard) |
|---|---|---|
| monitor-1 (8090) | 151 | 151 (figé) |
| monitor-2 (8091) | 10 | 69 et en hausse |

`kafka-consumer-groups --describe` montre un seul propriétaire pour la partition (adresse 172.18.0.11, celle de `monitor-2`). Deux instances dans le même groupe n'ont d'intérêt que s'il y a plusieurs partitions : le parallélisme maximal est le nombre de partitions. Et le nouveau n'a vu que les événements arrivés après le rééquilibrage, pas l'historique.

**b) Deux groupes différents (`monitor` et `monitor-b`).** Chaque groupe a son propre offset, donc chacun reçoit **tous** les événements. `monitor-b`, créé en retard, a relu tout le topic depuis le début (`earliest`) :

| Groupe | Offset | Fin du topic | Événements reçus |
|---|---|---|---|
| monitor | 1149 | 1149 | seulement ceux de sa partition, après rééquilibrage (200 pour `monitor-2`) |
| monitor-b | 1154 | 1154 | **1155** : tout l'historique puis le direct |

Dashboard : 388 repas pour `monitor-b` contre 69 pour `monitor-2`. C'est le mode "publication-abonnement" : plusieurs applications indépendantes (moniteur, outil d'audit, archivage) lisent le même flux sans se gêner.

**c) Même groupe, mais trois partitions : pourquoi on a choisi une seule partition.** Topic créé à la main avec `--partitions 3`, deux moniteurs dans le même groupe. La clé `philosopherId` envoie tous les événements d'un philosophe dans la même partition (l'ordre par clé est respecté) : `monitor-1` a reçu P0, P2 et P3, `monitor-2` P1 et P4. Mais chaque moniteur ne voit qu'une partie des voisins, et dans un ordre qui n'est plus l'ordre réel entre philosophes de partitions différentes. Résultat, en mode LOCKED où le superviseur confirme **0 double attribution** : `monitor-1` affichait **14 violations** (par exemple "P1 et P0 mangent en même temps avec la fourchette F1"), toutes fausses.

Le vérificateur compare des événements de clés différentes (le `DONE` de P1 doit précéder le `EATING` de P2). Kafka n'ordonne qu'à l'intérieur d'une partition, donc il lui faut une seule partition, ou un vérificateur qui trie par horloge de Lamport avec une fenêtre d'attente. On a pris la première solution : c'est la plus simple, et 5 philosophes produisent peu de messages.

## 5. Comparaison HTTP et Kafka pour ce problème

| Critère | HTTP (RestTemplate) | Kafka |
|---|---|---|
| Latence | appel direct. Mesure : `TokenHttpTest`, 200 repas en TOKEN, **2,8 s** (5 applications dans une JVM) | un détour par le broker. Mesure : `TokenKafkaTest`, mêmes 200 repas, **6,6 s** avec un Kafka embarqué, démarrage des consommateurs compris. LOCKED en Kafka : 6,8 s. Compter 2 à 3 fois plus lent ici |
| Couplage | l'émetteur connaît l'adresse du destinataire (Eureka) et doit l'attendre vivant | l'émetteur ne connaît que le nom d'un topic : plus d'Eureka pour les messages, ni d'ordre de démarrage |
| Disponibilité | destinataire arrêté : retry, circuit breaker, file en mémoire | destinataire arrêté : rien à faire côté émetteur |
| Persistance | aucune : message en vol ou en file mémoire perdu si l'émetteur s'arrête | topic sur disque, relu à la demande (offset) : expériences 2 et 4b |
| Ordre | par connexion et par voisin (une file par voisin dans `HttpOutbox`) ; pas d'ordre global | par partition. Par clé si on choisit bien la clé, global avec une seule partition |
| Réponse | immédiate (l'horloge du moniteur revient) | requête/réponse à écrire soi-même (`requestId`, deux topics) ; pas de réponse pour les événements |
| Doublons | retry, donc possibles | au moins une livraison, donc possibles : `requestId` et `seq` |
| Diffusion | une requête par destinataire | un seul message pour tous les groupes abonnés (expérience 4b) |
| Complexité | faible | un broker à exploiter, des topics, des groupes, une mémoire de 300 à 500 Mo en plus |

Pour ce problème, HTTP suffit, et il est plus rapide parce que tout est local. Kafka apporte surtout la reprise après panne du moniteur et un couplage plus faible. Il ne règle pas la perte d'état d'un philosophe.

## 6. Docker

### Rôle du mapping de ports (`8090:8090`)

`ports: "8090:8090"` signifie `port de l'hôte : port du conteneur`. Le conteneur a son propre réseau : le processus qui écoute sur 8090 dans le conteneur n'est pas joignable depuis le Mac. Le mapping demande à Docker Desktop de rediriger `localhost:8090` du Mac vers le port 8090 du conteneur. Il sert uniquement au **Mac** (navigateur, `curl`, `run-local.sh`) : on publie `8090` (dashboard), `8761` (Eureka) et `9092` (Kafka, pour les outils `kafka-*`). Les philosophes et le superviseur n'ont pas de mapping, personne ne les appelle depuis le Mac. On peut changer le port de gauche (`8091:8090`) sans toucher au service : c'est ce que fait la commande `monitor-2` ci-dessus.

### Réseau interne de Compose et résolution par nom

Compose crée un réseau (`dining-philosophers_default`) et y branche tous les conteneurs. Entre eux, **aucun mapping n'est nécessaire** : ils se parlent directement sur le port du conteneur (par exemple `http://eureka:8761`). Le DNS interne de Docker résout le nom du service Compose en l'adresse IP du conteneur : `eureka`, `kafka` et `monitor` sont des noms de services. C'est pour cela que `EUREKA_URL=http://eureka:8761/eureka` et `KAFKA_BOOTSTRAP=kafka:19092` fonctionnent dans les conteneurs, alors que `localhost` y désignerait le conteneur lui-même, jamais Eureka.

Kafka a deux adresses annoncées, parce qu'un client doit joindre l'adresse que le broker lui annonce après la première connexion :

- `INTERNAL://kafka:19092` pour les conteneurs ;
- `EXTERNAL://localhost:9092` pour le Mac (`run-local.sh ... kafka`, outils `kafka-*`).

Entre elles, les services se trouvent par Eureka. Les philosophes s'y enregistrent avec leur adresse IP de conteneur (`prefer-ip-address: true`), que les autres joignent sur le réseau de Compose.

### Dockerfiles multi-stage

Chaque Dockerfile a deux étapes : `eclipse-temurin:21-jdk` compile avec `./mvnw -pl <module> -am` (cache `~/.m2` via `--mount=type=cache`), puis `eclipse-temurin:21-jre` ne garde que le jar copié. L'image finale n'a ni Maven, ni sources, ni JDK. Le jar du moniteur et du superviseur se termine par `-exec.jar` (le jar normal sert de dépendance aux tests du philosophe). Le contexte de build est la racine du dépôt (le module `common` est partagé), et `.dockerignore` exclut `target/`, `logs/` et `.git/`. Le conteneur tourne avec un utilisateur non administrateur, et `exec java` fait recevoir `SIGTERM` à la JVM pour un arrêt propre.

Premier build des 4 images : 2 min 38 s. Taille : 171 à 208 Mo de contenu par image (619 à 695 Mo sur disque).

### Mémoire

Docker Desktop : 3,8 Go pour 8 JVM Spring Boot et Kafka. Chaque JVM : `-Xmx160m -Xss512k -XX:MaxMetaspaceSize=128m -XX:ReservedCodeCacheSize=40m -XX:+UseSerialGC -XX:TieredStopAtLevel=1`. Kafka : `KAFKA_HEAP_OPTS=-Xms256m -Xmx384m`. Le heap n'est qu'une partie de la consommation (metaspace, piles de threads, tampons), d'où des `mem_limit` plus grands que `-Xmx`.

| Conteneur | `mem_limit` | Mesuré (`docker stats`, régime établi) |
|---|---|---|
| kafka | 640 Mo | 359 Mo (TOKEN), 517 Mo (LOCKED) |
| eureka | 360 Mo | 305 Mo |
| monitor | 400 Mo | 313 Mo |
| supervisor | 320 Mo | 261 à 268 Mo |
| philosopher-0 à 4 | 5 x 320 Mo | 198 à 229 Mo chacun |
| **Total** | **3 320 Mo** | **2 289 à 2 315 Mo (TOKEN, Kafka), 2 531 Mo (LOCKED, Kafka), 2 292 Mo (LOCKED, HTTP)** |

Aucun conteneur n'a été tué (`OOMKilled=false`). Un premier essai avec des limites de 300 Mo (Eureka à 296 Mo, philosophes à 255 Mo) était trop juste, d'où les limites actuelles. Avec le Mac de 8 Go, il reste de la place pour macOS et l'IDE, mais pas pour lancer en plus les JVM de `run-local.sh`.

### Démos réalisées

| Démo | Résultat |
|---|---|
| Kafka seul dans Docker + `./scripts/run-local.sh token kafka` | 5 philosophes, 0 violation, 0 interblocage, jetons visibles sur le dashboard |
| `MODE=token TRANSPORT=kafka MEALS=10 docker compose up` | 50 repas (10 par philosophe), **0 violation**, tous en état "fin" en 80 s |
| `MODE=locked TRANSPORT=kafka MEALS=10 docker compose up` | 50 repas, **0 violation**, 0 "Double attribution" dans le log du superviseur |
| `docker compose up` (locked, HTTP : le défaut) | 50 repas, 0 violation |

## 7. Ce que je dois savoir expliquer

**Kafka**

- *Un topic, une partition, un offset.* Un topic est un journal où l'on ajoute des messages. Il est coupé en partitions ; chaque message y reçoit un numéro (offset). Un consommateur lit à partir d'un offset, et Kafka garde le dernier offset validé de chaque groupe. Lire ne supprime rien : c'est la différence avec une file de messages classique.
- *La clé.* Elle décide de la partition (hachage). Même clé, même partition, donc ordre conservé pour cette clé. Pas d'ordre entre partitions : c'est pourquoi `philosopher-events` n'en a qu'une.
- *Groupe de consommateurs.* Dans un groupe, chaque partition va à un seul consommateur (partage du travail). Des groupes différents reçoivent chacun tous les messages. Quand un consommateur entre ou sort, Kafka réattribue les partitions : c'est le rééquilibrage.
- *Pourquoi un philosophe a son propre groupe pour `fork-replies`* : sinon une réponse irait au hasard à l'un des cinq. Pourquoi le superviseur a un groupe unique : une requête ne doit être traitée qu'une fois.
- *Corrélation.* Kafka n'a pas de requête/réponse : le `requestId` écrit dans la requête est recopié dans la réponse, et le philosophe réveille le bon `CompletableFuture`.
- *Livraison au moins une fois.* Un message peut être livré deux fois (reprise avant la validation de l'offset), donc le traitement doit être idempotent : `requestId` du moniteur, `requestId` et `seq` des jetons.
- *KRaft.* Kafka sans ZooKeeper : le broker gère lui-même ses métadonnées (`process.roles=broker,controller`). Une seule instance ici, donc `replication.factor=1` partout.
- *Pourquoi `earliest`.* Sans lui, un message publié avant la création du groupe serait ignoré.
- *Pourquoi on supprime les topics entre deux lancements* : Kafka garde les messages, mais l'état des philosophes (en mémoire) repart de zéro.

**Docker**

- Image (modèle) et conteneur (instance) ; Dockerfile multi-stage et ce qu'il évite d'embarquer ; cache des couches (`COPY . .` avant `mvnw` invalide le cache, mais `~/.m2` est conservé par `--mount=type=cache`).
- `ports` (hôte vers conteneur) et réseau interne (nom du service comme adresse) : section 6.
- `mem_limit` : au-delà, le noyau tue le conteneur (`OOMKilled`). `-Xmx` limite seulement le heap, pas le reste de la JVM, d'où une marge.
- `depends_on` avec `condition: service_healthy` et `healthcheck` : attendre que le service soit prêt, pas seulement démarré.
- Les variables d'environnement `PHILOSOPHER_MODE`, `PHILOSOPHER_TRANSPORT`... sont lues par Spring (liaison relâchée : `PHILOSOPHER_NAIVE_PAUSE_MS` devient `philosopher.naive-pause-ms`). Le superviseur ne connaît que `naive`, `unsafe`, `locked` : en `spoiled` et `token`, un petit script d'entrée le démarre en `locked`, inactif.
- `localhost` dans un conteneur désigne le conteneur lui-même. Pour joindre Kafka depuis le Mac, il faut l'adresse annoncée `localhost:9092` ; depuis un conteneur, `kafka:19092`.
- `docker pause` (SIGSTOP : état conservé) contre `docker stop` (le processus s'arrête, son état en mémoire est perdu).
