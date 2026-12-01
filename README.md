# Le dîner des philosophes en microservices

Projet d'école (Master Informatique). Sujet : [docs/sujet.pdf](docs/sujet.pdf). Spécification de référence : [docs/SPEC.md](docs/SPEC.md).

## État d'avancement

| Tag | Contenu | Fait |
|---|---|---|
| v1-base | Partie 1 : philosophes gâtés, moniteur, horloge de Lamport, Eureka | oui |
| v2-supervisor | Parties 2, 3.1, 3.2 : superviseur naïf, sans verrou, avec verrou | non |
| v3-distributed | Partie 3.3 : protocole à jetons entre voisins | non |
| v4-kafka-docker | Kafka, Docker, Docker Compose | non |
| v5-final | Tests, résilience, rapport | non |

## Architecture (partie 1)

```
 philosopher-service (x5, ports 8100 à 8104)
        |  POST /events (HUNGRY, EATING, DONE, FINISHED + horloge de Lamport)
        v
 monitor-service (8090) : H2, vérificateur, dashboard
        ^
        |  les adresses sont trouvées via Eureka (discovery-server, 8761)
```

| Module | Rôle | Port |
|---|---|---|
| common | `PhilosopherEvent`, `EventType`, `LamportClock` | |
| discovery-server | Eureka | 8761 |
| monitor-service | reçoit et stocke les événements, vérifie les fourchettes, dashboard Thymeleaf | 8090 |
| philosopher-service | un philosophe (même application lancée N fois) | 8100 + id |

### Mode SPOILED (partie 1)

Les philosophes sont gâtés : aucune fourchette n'est réellement partagée, chacun mange quand il veut.
Le moniteur détecte quand même que deux voisins mangent en même temps avec la même fourchette.
**Les violations affichées sur le dashboard sont donc normales dans ce mode** : elles montrent le problème que les parties suivantes vont résoudre.

### Horloge de Lamport

- événement local : `horloge = horloge + 1` (`LamportClock.tick()`) ;
- réception d'un message : `horloge = max(horloge, reçu) + 1` (`LamportClock.receive()`).

Un philosophe incrémente son horloge à chaque événement envoyé. Le moniteur répond avec son horloge, que le philosophe fusionne dans la sienne. Le dashboard trie les événements par `(lamport, philosopherId)`.

### Boucle du philosophe

Réfléchit, `HUNGRY`, `strategy.acquire`, `EATING`, mange, `DONE`, `strategy.release`, et recommence. Après `philosopher.meals` repas il envoie `FINISHED`.
`DONE` part avant `release` pour que le moniteur ne voie pas une fausse violation.
Le comportement par mode est dans l'interface `ForkStrategy` (pattern Strategy). Seul `SpoiledForkStrategy` existe pour l'instant.

## Prérequis

- Java 21
- rien d'autre : le wrapper Maven (`./mvnw`) télécharge Maven

## Lancer

```bash
./mvnw verify                 # compile et lance tous les tests
./scripts/run-local.sh        # Eureka + moniteur + 5 philosophes
```

Puis ouvrir :

- dashboard : http://localhost:8090 (rafraîchi chaque seconde)
- Eureka : http://localhost:8761

Les logs sont dans `logs/` (par exemple `tail -f logs/philosopher-0.log`). `Ctrl+C` arrête tout.
Des options peuvent être passées aux philosophes, par exemple `./scripts/run-local.sh --philosopher.meals=3`.

### Configuration d'un philosophe

Dans [philosopher-service/src/main/resources/application.yml](philosopher-service/src/main/resources/application.yml), modifiable en ligne de commande :

| Propriété | Défaut | Rôle |
|---|---|---|
| `philosopher.id` | 0 | numéro du philosophe (et port = 8100 + id, à passer avec `--server.port`) |
| `philosopher.count` | 5 | nombre de philosophes N |
| `philosopher.meals` | 10 | repas avant la fin (0 = infini) |
| `philosopher.think-ms.min/max` | 1000 / 3000 | durée de réflexion aléatoire |
| `philosopher.eat-ms.min/max` | 1000 / 2000 | durée de repas aléatoire |
| `philosopher.mode` | SPOILED | SPOILED pour l'instant |
| `forks.assignment` | NEIGHBOR | NEIGHBOR : Fi et F(i+1) ; ROTATING : le voisin change à chaque repas |

Lancer un philosophe à la main (après avoir lancé Eureka et le moniteur) :

```bash
java -jar philosopher-service/target/philosopher-service-1.0.0-SNAPSHOT.jar --philosopher.id=2 --server.port=8102
```

## Tests

- `LamportClockTest` : règles de l'horloge, y compris en concurrence.
- `PhilosopherLoopTest` : boucle du philosophe avec un faux moniteur (Mockito), ordre des événements, attribution des fourchettes.
- `ForkConflictVerifierTest` et `MonitorApplicationTests` : vérificateur et réception d'événements côté moniteur.

## Notes

- Si un événement n'arrive pas au moniteur (moniteur arrêté ou injoignable), le philosophe continue et l'événement est perdu. Le dashboard est alors incomplet, sans autre conséquence en partie 1.
- Un événement renvoyé avec le même `requestId` est ignoré par le moniteur.
