# Préparation à la soutenance

Document personnel d'entraînement. Rapport complet : [rapport.md](rapport.md) (PDF : [rapport.pdf](rapport.pdf)). Détails et mesures : [results/](results/).

## 1. Les chiffres clés à connaître par cœur

| Sujet | Chiffre |
|---|---|
| Philosophes, fourchettes | N = 5 |
| Tests | **97** tests, 21 classes, tous verts ; `./mvnw clean verify` : environ 1 min 7 s sur un clone neuf |
| Code | environ 2 900 lignes de Java, 5 modules |
| Ports | Eureka 8761, superviseur 8080, moniteur 8090, philosophes 8100 à 8104 |
| Double attribution en UNSAFE (50 repas réels) | 2 à 4 violations selon l'exécution |
| Interblocage en NAIVE | visible environ 20 s après le lancement (pause de 1,5 s entre les deux fourchettes) |
| Famine résiduelle LOCKED | écart de 7 à 20 % entre philosophes (110 à 138 repas en 3 s) |
| TOKEN | écart de 0 à 2 % (58 à 60 repas en 3 s), environ deux fois moins de repas que LOCKED |
| Contre-épreuve Lamport | sans fusion de l'horloge du superviseur : **48 à 59 faux chevauchements** sur 200 repas ; avec : 0 |
| Messages TOKEN par repas | 4 demandes + 4 releases + environ 2 jetons = 10 pour N = 5 |
| Stress TOKEN | 1 509 repas en 26 s, 0 violation, 2 cessions seulement |
| Pause de P2 (20 s) | 1 repas pendant la pause, 147 dans les 30 s suivantes, circuit `peer-2` seul ouvert |
| Resilience4j | retry 3 essais (500 ms, 1 s vers le superviseur ; 200 ms, 400 ms entre philosophes) ; circuit : 50 % d'échecs sur 6 appels (minimum 3), ouvert 10 s (superviseur) ou 5 s (pairs) |
| Reprise après arrêt du superviseur | 9 s (26 s avant de réduire le cache d'Eureka de 30 s à 3 s) |
| Kafka topics | `philosopher-events` (1 partition), `fork-requests` (5), `fork-replies`, `philosopher-{id}-inbox` |
| Kafka : 3 partitions pour les événements | 14 fausses violations (0 vraie) |
| Arrêt du moniteur | lag 23, puis 156 après 40 s, puis 0 douze secondes après le redémarrage (210 événements rattrapés) |
| HTTP contre Kafka | 200 repas TOKEN : 2,8 s en HTTP, 6,6 s en Kafka (2 à 3 fois plus lent) |
| Mémoire Docker | limites cumulées 3 320 Mo, consommation réelle 2,3 à 2,5 Go, JVM `-Xmx160m`, Kafka `-Xmx384m` |
| Premier build Docker | 2 min 38 s (4 images) |

## 2. Les 25 questions les plus probables

**1. Pourquoi les philosophes gâtés mangent-ils tous en même temps, et pourquoi le moniteur affiche du gris ?**
Aucune fourchette n'est partagée, donc rien ne les empêche. Le chevauchement détecté est attendu : c'est le problème à résoudre, pas une erreur. Dès que le mode n'est plus SPOILED, il s'affiche en rouge.

**2. Comment fonctionne l'horloge de Lamport ?**
Deux règles : événement local, `+1` ; réception d'un message portant `m`, `max(horloge, m) + 1`. Elle ne mesure pas le temps, elle respecte la causalité : si A précède B, alors L(A) < L(B).

**3. Lamport donne-t-il un ordre total ?**
Non, un ordre partiel : deux événements concurrents (sans chaîne de messages) ont des valeurs quelconques. On obtient un ordre total en triant par `(lamport, philosopherId)`, mais l'ordre entre concurrents est arbitraire. L(A) < L(B) n'implique pas que A précède B.

**4. Pourquoi la version naïve donne-t-elle deux fois la même fourchette ?**
« Est-elle libre ? » et « prends-la » sont deux requêtes. Entre les deux, un voisin vérifie aussi : les deux voient « libre » et prennent. C'est une condition de course check-then-act.

**5. Comment rendez-vous la course reproductible dans un test ?**
Je force l'ordre : une `CyclicBarrier` fait attendre le faux client jusqu'à ce que les deux philosophes aient vérifié, avant de répondre. En UNSAFE, une pause de 200 ms entre vérifier et réserver.

**6. Qu'est-ce qu'un interblocage et quelles sont les conditions de Coffman ?**
Plus personne n'avance. Quatre conditions : exclusion mutuelle, attente en tenant une ressource, pas de réquisition, attente circulaire. Naive les réunit : chacun tient Fi et attend F(i+1).

**7. Quelle condition cassent LOCKED et TOKEN ?**
LOCKED casse « attente en tenant une ressource » : on prend les deux fourchettes ensemble ou aucune. TOKEN casse « pas de réquisition » : un affamé rend un jeton à une demande plus ancienne.

**8. Que fait exactement le verrou ?**
Un `ReentrantLock` rend « vérifier les deux puis réserver les deux » atomique : un seul thread à la fois. Il couvre aussi la mise à jour de l'horloge. `release` vérifie le propriétaire.

**9. Le verrou suffit-il ?**
Non. Il garantit la sûreté et l'absence d'interblocage, pas l'équité. Pas de file d'attente : celui qui redemande au bon moment gagne (écart de 7 à 20 %). Famine n'est pas interblocage : en famine, certains avancent moins.

**10. Pourquoi UNSAFE existe-t-il alors que LOCKED est correct ?**
Pour démontrer que demander les deux d'un coup ne suffit pas : l'interblocage disparaît mais la course revient côté serveur, car le serveur a plusieurs threads.

**11. Pourquoi la causalité de Lamport passe-t-elle par le superviseur ?**
Les philosophes ne se parlent pas. Le superviseur répond avec son horloge lue après l'opération, le philosophe la fusionne : DONE de A < release < réponse à B < EATING de B. Sans cela, le moniteur voit de faux chevauchements : 48 à 59 sur 200 repas (contre-épreuve).

**12. Expliquez le protocole à jetons en une phrase.**
Un jeton par fourchette ; on diffuse sa demande avec un ticket de Lamport ; un jeton qui ne sert pas à un repas en cours va à la demande au plus petit ticket qui le veut.

**13. Pourquoi un philosophe affamé cède-t-il un jeton ?**
Si une demande plus ancienne le veut, il le lui donne, sinon un cercle d'attente peut se former. C'est ce qui évite l'interblocage (exemple N = 3 : P1 rend F1 à P0). Il garde son ticket et récupère le jeton plus tard.

**14. Pourquoi un philosophe qui mange ne cède-t-il jamais ?**
Il utilise ses fourchettes : céder casserait l'exclusion mutuelle. Il cède à la fin du repas, à la demande la plus prioritaire.

**15. Comment prouvez-vous l'exclusion mutuelle ?**
Un seul jeton par fourchette, retiré de l'expéditeur avant l'envoi, accepté seulement si `seq` est plus grand que le dernier vu. On ne mange qu'avec tous ses jetons, et ils ne bougent pas pendant le repas. Deux voisins avec la même fourchette demanderaient deux jetons.

**16. Pourquoi pas de famine en TOKEN ?**
La demande garde son ticket jusqu'au repas. Une fois qu'un philosophe la connaît, ses propres tickets suivants sont plus grands. Il ne peut passer devant qu'un nombre fini de demandes déjà parties, donc l'attente est bornée.

**17. À quoi servent `requestId` et `seq` ?**
Un retry peut renvoyer un message déjà arrivé. `requestId` : une demande reçue deux fois est ignorée. `seq` : +1 à chaque transfert, un jeton avec `seq` inférieur ou égal au dernier vu est ignoré. Sans `seq`, un retry pourrait créer un deuxième jeton.

**18. Pourquoi une `BlockingQueue` et un seul thread dans `TokenNode` ?**
Les messages arrivent en parallèle. Au lieu de verrouiller l'état partout, un seul thread applique tout, un message à la fois. Pas de verrou, pas de course.

**19. LOCKED ou TOKEN, lequel choisir ?**
Équité contre débit. TOKEN : écart 0 à 2 %, pas de point central, mais environ deux fois moins de repas (effet de convoi) et 10 messages par repas. LOCKED : meilleur débit, mais inéquitable et le superviseur est un point central.

**20. Qu'est-ce que l'effet de convoi ?**
Pour respecter l'ordre des tickets, un philosophe prioritaire garde un jeton qu'il ne peut pas encore utiliser, et son voisin moins prioritaire attend alors que la fourchette est libre. Version extrême : P2 en pause, un seul repas servi sur toute la table en 20 s.

**21. Retry, circuit breaker et fallback : différence ?**
Retry : réessayer un appel raté avec une attente croissante. Circuit breaker : arrêter d'appeler un service en panne (état OPEN), retester de temps en temps (HALF_OPEN), refermer (CLOSED). Fallback : le plan B quand tout échoue (ici : patienter, ou remettre le message en file).

**22. Pourquoi un circuit breaker par voisin ?**
Pour qu'un voisin en panne n'ouvre que son propre circuit (`peer-2`) et que les échanges avec les autres continuent. Nom du circuit donné par l'expression `#circuit`.

**23. Pourquoi une seule partition pour `philosopher-events` ?**
Kafka n'ordonne qu'à l'intérieur d'une partition. Le vérificateur compare des événements de philosophes différents (DONE de P1 avant EATING de P2). Avec 3 partitions : 14 fausses violations, mesurées. Une partition suffit pour 5 philosophes.

**24. Différence entre partition, clé et groupe de consommateurs ?**
La clé décide de la partition (même clé, même partition, ordre conservé). Dans un groupe, chaque partition va à un seul consommateur (partage du travail). Des groupes différents reçoivent chacun tous les messages. Philosophes : un groupe chacun pour `fork-replies` ; superviseur : un groupe unique.

**25. Quelles sont les limites du projet ?**
Jeton perdu si son détenteur meurt pour de bon ; jeton dupliqué si un philosophe redémarre avec un état neuf ; superviseur et moniteur en mémoire ; diffusion en N². Pistes : persistance JPA, échange au démarrage avec les pairs, détection de panne et régénération, ou ZooKeeper (partie 3.4, hors périmètre). Les tests ne remplacent pas une vérification formelle.

### Questions bonus (si le temps le permet)

- *Pourquoi `DONE` avant `release` ?* Sinon un voisin pourrait manger avant que le moniteur sache que j'ai fini : fausse violation.
- *Pourquoi pas de retry vers le superviseur en Kafka ?* Il exécuterait la requête deux fois, et le second `take-pair` serait refusé pour toujours.
- *Que garde Kafka, que ne garde-t-il pas ?* Les messages, pas l'état. `docker pause` conserve l'état d'un philosophe, `docker stop` puis `start` le remet à zéro.
- *Pourquoi HTTP suffit ici ?* Tout est local, HTTP est 2 à 3 fois plus rapide. Kafka apporte reprise du moniteur et couplage faible.
- *Que prouvent 200 repas sans violation ?* Que l'erreur est improbable, pas impossible : il faudrait une vérification formelle (TLA+ par exemple).

## 3. Parcours guidé du code

Ordre conseillé, environ 6 à 8 minutes. Chemins depuis la racine du dépôt.

### 3.1 `ForkStrategy` : le pattern Strategy
Fichier : `philosopher-service/src/main/java/com/philosophers/philosopher/ForkStrategy.java` (18 lignes), puis `ForkStrategyConfig.java`.
Dire : « Une interface, `acquire` et `release`. Une implémentation par mode : Spoiled, Naive, Pair (UNSAFE et LOCKED, car la différence est côté superviseur) et Token. La boucle du philosophe ne sait pas quel mode elle joue. `ForkStrategyConfig` choisit par un `switch` sur `philosopher.mode`. » Montrer le `switch` de 8 lignes.

### 3.2 `ForkService` : le superviseur
Fichier : `supervisor-service/src/main/java/com/philosophers/supervisor/ForkService.java`, méthode `handle` (en bas) et `takePair`.
Dire : « Toutes les requêtes passent par `handle`. En LOCKED, il prend le `ReentrantLock`, fait `clock.receive(lamport reçu)`, exécute l'opération, répond avec l'horloge lue après. En UNSAFE, même code sans verrou, avec une pause de 200 ms entre vérifier et réserver : c'est la faille. En NAIVE, aucun contrôle. » Montrer dans `takePair` le `if (mode == Mode.UNSAFE) pause(...)`.

### 3.3 `LamportClock`
Fichier : `common/src/main/java/com/philosophers/common/LamportClock.java` (41 lignes).
Dire : « Deux méthodes : `tick` fait +1, `receive` fait `max + 1`. `synchronized` car la boucle et les contrôleurs partagent l'horloge. Le reste du projet n'ajoute que des endroits où on appelle `receive` : réponse du moniteur, réponse du superviseur, chaque message du protocole à jetons. »

### 3.4 `TokenNode.applyRule` : le cœur du protocole
Fichier : `philosopher-service/src/main/java/com/philosophers/philosopher/TokenNode.java`, `applyRule` (ligne 238), puis `onRequest` (200), `onToken` (211), `giveToken` (267).
Dire : « Un seul thread vide la `BlockingQueue` `inbox`, donc pas de verrou. Après chaque message, `applyRule` : pour chaque jeton que je tiens, si je mange avec, je ne le cède jamais ; sinon je cherche la demande la plus prioritaire qui le veut dans la file triée par `(ts, id)` ; si c'est une autre que moi, je lui donne. Puis si j'ai tous mes jetons, je passe EATING et j'ouvre le loquet qui réveille le philosophe. » Montrer `giveToken` : `seq + 1` à chaque transfert, et le log « cède le jeton ».

### 3.5 `PeerClient` : la résilience entre philosophes
Fichier : `philosopher-service/src/main/java/com/philosophers/philosopher/PeerClient.java` (annotations ligne 45), puis `HttpOutbox.java` et le bloc `resilience4j` de `application.yml`.
Dire : « `@Retry` puis `@CircuitBreaker(name = "#circuit")` : le nom vient du paramètre, `peer-0`, `peer-1`..., donc un circuit par voisin. Le fallback `sendLater` renvoie `false`, et `HttpOutbox`, qui a une file et un thread par voisin, remet le message en tête et réessaie plus tard. Rien n'est perdu tant que le processus vit. »

### 3.6 Configuration Kafka
Fichiers : `philosopher-service/src/main/resources/application.yml` (section `spring.kafka`), `KafkaTopicsConfig.java`, `KafkaOutbox.java`, `TokenInboxListener.java`, `common/.../Topics.java`.
Dire : « Trois lignes qui comptent dans le YAML : `auto-offset-reset: earliest` pour qu'un groupe lise ce qui l'attend, `acks: all` côté producteur, et JSON avec `ErrorHandlingDeserializer`. `KafkaTopicsConfig` crée les topics : 1 partition pour les événements, 5 pour `fork-requests`, une boîte `philosopher-{id}-inbox` par philosophe en TOKEN. `KafkaOutbox` publie dans la boîte du destinataire, `TokenInboxListener` lit la sienne avec le groupe `philosopher-{id}` et dépose dans le `TokenNode`. La logique du protocole n'a pas changé, seul le tuyau. »

### 3.7 `docker-compose.yml`
Fichier : `docker-compose.yml`.
Dire : « Kafka en KRaft avec deux listeners annoncés : `INTERNAL://kafka:19092` pour les conteneurs, `EXTERNAL://localhost:9092` pour le Mac. Les services se parlent par nom de service sur le réseau Compose ; `ports` ne sert qu'au Mac. `depends_on` avec `service_healthy`. Le mode et le transport viennent de `MODE` et `TRANSPORT`. Chaque conteneur a un `mem_limit` et chaque JVM un `-Xmx160m` : 3 320 Mo au total pour un Docker Desktop limité à 3,8 Go. » Montrer les ancres YAML `x-java` et `x-philosopher`.

## 4. Script de démo (5 minutes)

Toutes les commandes se lancent depuis la racine du dépôt. Dashboard : http://localhost:8090. Arrêter chaque démo avec `Ctrl+C` avant la suivante. Les images Docker doivent être construites avant la démo (`docker compose build`).

**Préparation (avant d'entrer)** : un terminal à la racine, un navigateur sur `http://localhost:8090`, `./mvnw -q -DskipTests package` déjà fait.

| # | Durée | Commande | À l'écran | À dire |
|---|---|---|---|---|
| 1 | 30 s | `./scripts/run-local.sh spoiled --philosopher.meals=0` | dashboard, cases grises « chevauchements attendus » | « Partie 1 : aucune fourchette partagée. Tout le monde mange en même temps, le moniteur le voit et l'affiche en gris : c'est le problème. Les événements sont triés par horloge de Lamport. » |
| 2 | 60 s | `./scripts/run-local.sh naive` | environ 20 s plus tard, bandeau rouge « Interblocage », `curl -s localhost:8080/forks` | « Superviseur naïf, une fourchette à la fois. Chacun tient Fi et attend F(i+1) : attente circulaire. Les 4 conditions de Coffman sont réunies. Le superviseur confirme : Pi tient Fi pour tout i. » |
| 3 | 45 s | `./scripts/run-local.sh locked --philosopher.meals=0` | « Aucune violation », attentes moyennes, table des fourchettes | « Même philosophes, superviseur avec `ReentrantLock` : vérifier et réserver les deux, atomique. Plus de course, plus d'interblocage. Mais pas d'équité : écart de 7 à 20 %. » |
| 4 | 60 s | `./scripts/run-local.sh token --philosopher.meals=0` puis `curl -s localhost:8100/protocol/state` | dashboard : jetons et seq par fourchette, demandes avec tickets ; le log `tail -f logs/philosopher-1.log` montre « donne le jeton » et « détient les jetons : il mange » | « Plus de superviseur. Un jeton par fourchette, demande diffusée avec un ticket de Lamport, le jeton va au plus petit ticket. Une cession (un affamé rend son jeton à une demande plus ancienne) est rare en régime normal : 2 sur 1 509 repas en stress, mais c'est elle qui évite l'interblocage. Aucune violation, écart entre philosophes de 0 à 2 %. » |
| 5 | 90 s | `MODE=token TRANSPORT=kafka docker compose up -d` puis `docker compose ps` | conteneurs `healthy`, dashboard, puis `docker stats --no-stream` | « Les mêmes philosophes, dans Docker, avec Kafka comme transport. Les services se parlent par nom de service, Kafka annonce deux adresses. Mémoire : environ 2,3 Go pour 8 JVM et Kafka. » |
| 6 | 30 s (optionnel) | `docker stop dining-philosophers-monitor-1`, attendre 30 s, `docker start dining-philosophers-monitor-1` | le moniteur rattrape le retard | « Kafka garde les événements : le lag monte pendant l'arrêt et revient à 0 au redémarrage. En HTTP, ils auraient été perdus. » |

Dans la démo 5, ajouter `MEALS=0` (`MODE=token TRANSPORT=kafka MEALS=0 docker compose up -d`) si on veut une démo sans fin. Fin de démo : `docker compose down -v`.

Si le temps manque : sauter la démo 1, garder 2, 3, 4 et 5. Si la démo 2 ne montre pas l'interblocage assez vite : dire que le test `demonstratesNaiveDeadlock` le prouve en 1,5 s.

**Plan B** si Docker ne démarre pas : refaire la démo 4 en local et montrer `docs/results/kafka.md` (tableaux de lag et de groupes) et les figures du rapport.

## 5. Checklist avant la démo

À faire 15 minutes avant :

- [ ] Docker Desktop lancé et prêt (`docker info` répond), mémoire allouée à au moins 4 Go
- [ ] `caffeinate -dims &` lancé dans un terminal (le Mac ne doit pas se mettre en veille : Eureka expire les inscriptions)
- [ ] Mac branché sur secteur
- [ ] ports libres : `lsof -iTCP -sTCP:LISTEN -P | grep -E ':(8080|8090|8761|810[0-4]|9092)'` ne renvoie rien
- [ ] aucun reste de lancement précédent : `docker compose down -v` puis `docker ps -a` vide, `pkill -f 'target/.*SNAPSHOT'`
- [ ] applications lourdes fermées (IDE inutile, navigateurs, Teams, Slack)
- [ ] `./mvnw clean verify` vert (1 min 7 s) ou au moins `./mvnw -q -DskipTests package` fait
- [ ] images Docker construites : `docker compose build` (2 min 38 s la première fois)
- [ ] dashboard ouvert dans le navigateur, zoom agrandi, logs dans `logs/`
- [ ] `docs/rapport.pdf` ouvert à portée de main, `docs/results/` et ce fichier sous la main
- [ ] terminal en gros caractères, un onglet par démo

## 6. Phrases à retenir

- « Un test qui passe ne prouve rien tant que je n'ai pas vu qu'il pouvait échouer » : contre-épreuve de Lamport, 14 fausses violations avec 3 partitions.
- « LOCKED garantit la sûreté, TOKEN garantit en plus l'équité. »
- « Kafka garde les messages, pas l'état. »
- « Les tests montrent que ça marche sur ce que j'ai exécuté ; pour le prouver sur toutes les exécutions il faudrait une vérification formelle. »
