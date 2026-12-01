# SPEC du projet

## Périmètre (consigne de la professeure : seules les notions vues en TP sont obligatoires)
- Inclus :
  - parties 1, 2, 3.1, 3.2 ;
  - 3.3 en version distribuée entre voisins ;
  - tests ciblés (partie 4 allégée) ;
  - Docker, Docker Compose, Kafka, Eureka, Resilience4j.
- Exclus : 3.4 ZooKeeper, partie 5 Master–Worker, Kubernetes, CI/CD, Prometheus/Grafana, Testcontainers.

## Technologies (alignées sur les TP du cours)
- Java 21, Maven (wrapper mvnw), Spring Boot 3.5.x, Spring Cloud 2025.0.x.
- Spring Web + RestTemplate pour les appels entre services.
- Thymeleaf pour les pages.
- Spring Data JPA + H2.
- Eureka (discovery-server).
- Resilience4j avec annotations (@Retry, @CircuitBreaker) et méthodes fallback.
- Spring Kafka, avec Kafka dans Docker Compose.
- Dockerfile par service.
- Tests : JUnit 5 + Mockito (spring-boot-starter-test), rien d'autre.
- Code simple et lisible, niveau cours. Pas d'abstraction inutile. Commentaires et docs en français, identifiants en anglais, jamais de tiret cadratin.

## Modules (Maven multi-modules)
- common : DTO, LamportClock
- discovery-server : Eureka, port 8761
- monitor-service : port 8090
- supervisor-service : port 8080
- philosopher-service : une seule application lancée N fois, port 8100 + id
- docker-compose.yml, scripts/run-local.sh, docs/

## Philosophe
- Configuration :
  - philosopher.id, philosopher.count (N, défaut 5)
  - philosopher.meals (nombre de repas avant "fin", défaut 10, 0 = infini)
  - philosopher.think-ms et philosopher.eat-ms (min et max, durée aléatoire)
  - philosopher.mode = SPOILED | NAIVE | UNSAFE | LOCKED | TOKEN
  - philosopher.transport = HTTP | KAFKA
  - forks.assignment = NEIGHBOR (défaut) | ROTATING (bonus)
- Enregistré dans Eureka avec la metadata philosopherId. Trouve le moniteur, le superviseur et ses pairs via Eureka (DiscoveryClient).
- Affiche son état dans la console : réfléchit, a faim, mange, fin.
- Pattern Strategy : interface ForkStrategy { void acquire(int[] forks); void release(int[] forks); }, une implémentation par mode.
- Attribution des fourchettes :
  - NEIGHBOR : Fi et F((i+1) mod N).
  - ROTATING : au repas r (r >= 1), Fi et F((i + 1 + ((r-1) mod (N-1))) mod N).

## Moniteur (partie 1)
- Événement : {philosopherId, type, lamport, timestamp, forks, requestId}, avec type = HUNGRY | EATING | DONE | FINISHED.
- Horloge de Lamport : +1 à chaque événement local, max(local, reçu) + 1 à la réception d'un message.
- Réception : POST /events (transport HTTP) ou topic Kafka philosopher-events (transport KAFKA, clé = philosopherId).
- Stockage JPA/H2, tri par (lamport, philosopherId).
- Dashboard Thymeleaf (page /, rafraîchie chaque seconde) :
  - état et fourchettes de chaque philosophe ;
  - nombre de repas ;
  - attente moyenne et maximale ;
  - ordre de service ;
  - violations.
- Vérificateur : violation si deux philosophes sont EATING en même temps avec une fourchette commune.

## Superviseur (parties 2, 3.1, 3.2), supervisor.mode = naive | unsafe | locked
- API REST, appelée par RestTemplate (adresse trouvée via Eureka) :
  - GET /forks/{id}
  - POST /forks/{id}/take, POST /forks/{id}/release
  - POST /forks/take-pair, POST /forks/release-pair
- naive : le philosophe demande si une fourchette est libre puis la prend, une par une. Le superviseur ne fait aucun contrôle.
- unsafe : take-pair non atomique, avec un délai configurable entre la vérification et la réservation pour rendre la course reproductible.
- locked : ReentrantLock autour de "vérifier les deux puis réserver les deux". release vérifie le propriétaire.
- Quand tous les philosophes sont FINISHED, le superviseur affiche l'ordre dans lequel ils ont été servis.
- Transport KAFKA (session 3) : topic fork-requests consommé par le superviseur, topic fork-replies avec clé = philosopherId.

## Version distribuée (3.3), mode TOKEN, sans superviseur
- Chaque fourchette a un jeton unique. Au départ, Pi détient le jeton de Fi.
- État d'un nœud :
  - horloge Lamport, état (THINKING | HUNGRY | EATING), demande courante ;
  - file triée des demandes reçues {requestId, philosopherId, ts, forks} ;
  - jetons détenus {forkId, seq}.
- Messages :
  - POST /protocol/request {requestId, from, ts, forks}, envoyé à tous les autres philosophes
  - POST /protocol/token {forkId, seq, from, to}
  - POST /protocol/release {requestId, from}
- Priorité : ordre total (ts, philosopherId).
- Règle unique : un jeton qui ne sert pas à un repas en cours va à la demande en attente la plus prioritaire qui en a besoin (y compris la mienne). Conséquences :
  - un philosophe qui mange ne cède jamais ;
  - un philosophe affamé cède à une demande plus ancienne, ce qui empêche l'interblocage.
- Anti-famine : une demande garde son ts d'origine jusqu'au repas.
- Fin de repas : envoyer release, purger la file, réappliquer la règle.
- Fiabilité :
  - requestId unique, traitement idempotent ;
  - seq incrémenté à chaque transfert, le receveur ignore seq <= dernier vu ;
  - appels RestTemplate avec timeouts, @Retry (backoff) et @CircuitBreaker ;
  - en fallback, le message est remis en file pour être renvoyé plus tard.
- Concurrence interne : les contrôleurs déposent les messages dans une BlockingQueue, un seul thread applique toutes les modifications d'état.
- Transport KAFKA (session 3) : un topic par philosophe philosopher-{id}-inbox, groupe de consommateurs philosopher-{id}.
- Limite à documenter : le crash du détenteur d'un jeton fait perdre ce jeton.

## Docker
- Dockerfile multi-stage par service.
- docker-compose.yml : Kafka (KRaft), Eureka, moniteur, superviseur, 5 philosophes. Mode et transport par variables d'environnement (MODE, TRANSPORT). Docker Desktop est limité à 4 Go : le tout doit tenir dans 3,5 Go, donc un mem_limit par conteneur et -Xmx160m par JVM (Kafka : -Xmx384m).
- docker-compose.kafka.yml : Kafka seul, pour ./scripts/run-local.sh <mode> kafka.
- Images arm64 (Mac Apple Silicon) : apache/kafka, eclipse-temurin:21.
- Le README explique aussi comment lancer les services avec mvnw et seulement Kafka dans Docker.

## Tests (partie 4 allégée)
- JUnit 5 + Mockito : LamportClock, file des demandes, règle d'attribution des jetons, verrou du superviseur.
- Tests demonstrates* qui reproduisent les failles naive et unsafe (double attribution, interblocage, libération par un non-propriétaire), avec ExecutorService + CountDownLatch.
- @SpringBootTest : modes LOCKED et TOKEN, 200 repas sans violation ni interblocage.
- Résilience : service arrêté ou lent, observer retry, circuit breaker et fallback (scénario scripté + logs).
- Résultats dans docs/results/.

## Git
- Tags : v1-base, v2-supervisor, v3-distributed, v4-kafka-docker, v5-final.
- Chaque session se termine par git commit, git tag et git push (tags inclus).
