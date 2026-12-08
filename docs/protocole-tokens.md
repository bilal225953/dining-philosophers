# Protocole à jetons (partie 3.3, mode TOKEN)

Tag : `v3-distributed`. Pas de superviseur : les philosophes s'échangent directement les fourchettes, en HTTP.
Code : [TokenNode.java](../philosopher-service/src/main/java/com/philosophers/philosopher/TokenNode.java) (tout le protocole),
[TokenForkStrategy.java](../philosopher-service/src/main/java/com/philosophers/philosopher/TokenForkStrategy.java),
[ProtocolController.java](../philosopher-service/src/main/java/com/philosophers/philosopher/ProtocolController.java),
[PeerClient.java](../philosopher-service/src/main/java/com/philosophers/philosopher/PeerClient.java),
[HttpOutbox.java](../philosopher-service/src/main/java/com/philosophers/philosopher/HttpOutbox.java).
Mesures et tests : [results/partie-3-3.md](results/partie-3-3.md).

## 1. Le protocole en trois idées

1. **Un jeton par fourchette.** Avoir le jeton de F1, c'est avoir le droit d'utiliser F1. Il n'existe qu'un jeton par fourchette, donc une seule personne à la fois peut l'avoir. Au départ, Pi détient le jeton de Fi.
2. **Le ticket de Lamport donne la priorité.** Quand Pi a faim, il prend un ticket : la valeur de son horloge de Lamport (`ts`). Il envoie sa demande `(ts, Pi, fourchettes)` à **tous** les autres. Chacun range les demandes qu'il connaît dans une file triée par `(ts, philosopherId)` : le plus petit ticket passe en premier, et à ticket égal le plus petit numéro.
3. **Le moins prioritaire cède, et on garde son ticket.** Règle unique, appliquée après chaque message reçu :

   > Un jeton qui ne sert pas à un repas en cours va à la demande la plus prioritaire qui en a besoin (y compris la mienne).

   - Je mange : je ne cède rien (mes jetons servent au repas en cours).
   - J'ai faim et une demande plus ancienne que la mienne veut un de mes jetons : je le lui donne, même si je l'attendais.
   - Je réfléchis : je donne mes jetons à qui les demande.
   - Une demande garde son ticket jusqu'au repas : plus elle attend, plus elle devient prioritaire par rapport aux nouvelles.

Fin de repas : Pi diffuse un `release` (chacun retire sa demande de la file), puis réapplique la règle, ce qui envoie ses jetons aux demandes en attente.

### Messages (HTTP, adresses trouvées via Eureka avec la metadata `philosopherId`)

| Route | Contenu | Envoyé à | Effet chez le receveur |
|---|---|---|---|
| `POST /protocol/request` | `requestId, from, ts, forks` | tous les autres | horloge fusionnée avec `ts` ; demande ajoutée à la file (sauf doublon) |
| `POST /protocol/token` | `forkId, seq, from, to, lamport` | le bénéficiaire | horloge fusionnée ; jeton gardé si `seq` > dernier vu, sinon ignoré |
| `POST /protocol/release` | `requestId, from, ts, lamport` | tous les autres | horloge fusionnée ; demande retirée de la file et notée "servie" ; après le rendu, les demandes plus anciennes du même philosophe (ticket <= `ts`) aussi (section 7) |
| `GET /protocol/state` | | (lu par le moniteur) | état, jetons, demande en cours, file |

### État d'un nœud (`TokenNode`)

- horloge de Lamport, état `THINKING | HUNGRY | EATING`, demande en cours ;
- file des demandes, un `TreeSet` trié par `(ts, philosopherId)` ;
- jetons détenus `{forkId -> seq}` et dernier `seq` vu pour chaque fourchette ;
- `requestId` déjà servis (pour ignorer une demande qui arrive après son `release`).

### Un seul thread modifie l'état

Les contrôleurs HTTP et le thread du philosophe ne touchent jamais l'état : ils déposent des messages dans une `BlockingQueue` (`inbox`). Un seul thread (`token-node-i`) les prend un par un et applique les changements. Pas de verrou, pas de course possible sur l'état.
Les envois partent par `HttpOutbox` : une file et un thread d'envoi **par voisin**. Le thread du protocole n'attend donc jamais le réseau, un voisin lent ne retarde que ses propres messages, et les messages vers un même voisin partent dans l'ordre.

### Fiabilité

- `requestId` unique : une demande reçue deux fois (retry dont la première tentative était en fait arrivée) est ignorée. Une demande qui arrive après son `release` aussi.
- `seq` : +1 à chaque transfert. Un jeton reçu avec `seq` <= dernier vu est un doublon, ignoré. Sans cela, un retry pourrait créer un deuxième jeton.
- `RestTemplate` avec délais (connexion 2 s, lecture 3 s), `@Retry` (3 essais, 200 ms puis 400 ms), `@CircuitBreaker` **un par voisin** (`peer-0`, `peer-1`, ..., nommé par l'expression `#circuit`), et un fallback qui renvoie `false` : `HttpOutbox` remet alors le message en tête de la file de ce voisin et réessaie plus tard (`philosopher.unavailable-wait-ms`).

### Horloges de Lamport

Chaque message reçu (demande, jeton, release) est fusionné : `horloge = max(horloge, reçue) + 1`. Conséquence : si A rend une fourchette et que B la reçoit, on a DONE de A < envoi du jeton < EATING de B. Le moniteur, qui trie par `(lamport, philosopherId)`, voit donc toujours "A a fini" avant "B mange", sans faux chevauchement (vérifié en rejouant 200 repas dans l'ordre de Lamport à travers le vrai vérificateur, voir les tests).

## 2. Exemple pas à pas : N = 3, chacun tient son jeton et attend celui du voisin

P0 veut F0 et F1, P1 veut F1 et F2, P2 veut F2 et F0. Chacun tient déjà le jeton de sa première fourchette : c'est exactement la situation d'interblocage du mode naive. Les trois horloges valent 0, donc les trois tickets valent 1. Priorité : (1, P0) < (1, P1) < (1, P2).

Ce scénario est rejoué tel quel par le test `TokenProtocolTest.threePhilosophersEachHoldingTheirOwnTokenDoNotDeadlock`, qui vérifie chaque ligne du tableau.

| Étape | Ce qui se passe | Jetons de P0 | Jetons de P1 | Jetons de P2 | Pourquoi |
|---|---|---|---|---|---|
| 0 | départ | F0 | F1 | F2 | Pi détient Fi |
| 1 | les trois ont faim et diffusent (1, P0), (1, P1), (1, P2) | F0 | F1 | F2 | sans règle, chacun attendrait son voisin pour toujours |
| 2 | P1 reçoit (1, P0), qui veut F1 | F0 | | F2 | (1, P0) passe avant (1, P1) : **P1 cède F1** (seq 1), bien qu'il ait faim |
| 3 | P2 reçoit (1, P1), qui veut F2 | F0 | | | (1, P1) passe avant (1, P2) : **P2 cède F2** à P1 (seq 1) |
| 4 | P0 reçoit (1, P2), qui veut F0 | F0 | F2 | | (1, P0) passe avant (1, P2) : P0 garde F0 |
| 5 | P0 reçoit F1 | **F0, F1 : mange** | F2 | | il a ses deux jetons |
| 6 | P0 a fini : release | | **F1, F2 : mange** | F0 | F1 va à (1, P1), F0 va à (1, P2) |
| 7 | P1 a fini : release | | F1 | **F0, F2 : mange** | F2 va à (1, P2) ; personne ne veut F1, P1 la garde |

Les trois mangent, dans l'ordre des tickets. Le cercle d'attente est cassé à l'étape 2 : P1, moins prioritaire que P0, lui rend F1.

## 3. Diagramme de séquence : une demande, une cession, un release

P0 et P1 ont faim presque en même temps. P1 tient F1 et l'attendait aussi, mais le ticket de P0 est plus petit.

```mermaid
sequenceDiagram
    participant P0
    participant P1
    participant P2
    Note over P0: a faim, ticket ts=5<br/>détient F0
    Note over P1: a faim, ticket ts=7<br/>détient F1, attend F2
    Note over P2: réfléchit, détient F2
    P0->>P1: request(r0, from=0, ts=5, [F0, F1])
    P0->>P2: request(r0, from=0, ts=5, [F0, F1])
    P1->>P0: request(r1, from=1, ts=7, [F1, F2])
    P1->>P2: request(r1, from=1, ts=7, [F1, F2])
    P2->>P1: token(F2, seq=3, from=2, to=1)
    Note over P1: file : (5, P0) puis (7, P1)<br/>F1 va à (5, P0) : P1 cède
    P1->>P0: token(F1, seq=4, from=1, to=0)
    Note over P0: détient F0 et F1 : mange
    P1-->>P1: attend, garde son ticket ts=7
    Note over P0: fin du repas
    P0->>P1: release(r0, from=0)
    P0->>P2: release(r0, from=0)
    Note over P0: file : (7, P1) veut F1
    P0->>P1: token(F1, seq=5, from=0, to=1)
    Note over P1: détient F1 et F2 : mange
```

## 4. Preuves informelles

### Exclusion mutuelle (jamais deux voisins avec la même fourchette)

- Il existe exactement un jeton par fourchette : il est créé une fois au départ, chez Pi. Un transfert le retire de l'expéditeur **avant** l'envoi (`tokens.remove`), et le receveur ne l'ajoute que si `seq` est plus grand que le dernier vu. Un message dupliqué par un retry ne crée donc pas de deuxième jeton.
- Un philosophe ne passe `EATING` que s'il détient les jetons de toutes ses fourchettes.
- Pendant un repas, la règle saute les jetons du repas : ils ne bougent pas avant le `release`.
- Donc deux philosophes qui partagent une fourchette ne peuvent pas manger en même temps : il faudrait deux jetons pour cette fourchette.

### Pas d'interblocage (condition de Coffman cassée : "pas de réquisition")

Les quatre conditions de Coffman sont : exclusion mutuelle, attente en tenant une ressource, pas de réquisition, attente circulaire.
- Exclusion mutuelle : toujours là (un jeton par fourchette).
- Attente en tenant une ressource : toujours là (P1 peut tenir F1 en attendant F2).
- **Pas de réquisition : cassée.** Un jeton tenu par un philosophe affamé (qui ne mange pas) lui est retiré dès qu'une demande plus ancienne le réclame. C'est la seule différence avec le mode naive, et elle suffit.
- Attente circulaire : elle ne peut donc pas durer. Dans un cercle d'attente, prenons la demande R la plus ancienne du cercle. Chaque jeton dont R a besoin est soit chez un philosophe qui mange (il finit en un temps fini, puis la règle donne le jeton à la demande la plus prioritaire, R ou une plus ancienne encore), soit chez un philosophe affamé, dont la demande est plus récente que R : il cède dès qu'il connaît R, et il la connaîtra car R est diffusée à tous. R finit donc par réunir ses jetons et le cercle se défait.

Plus généralement, la demande la plus ancienne de toute la table finit toujours par manger. Elle sort de la file, la suivante devient la plus ancienne, et ainsi de suite.

### Pas de famine

- Une demande garde son ticket `ts` jusqu'au repas (jamais de nouveau ticket en attendant).
- Dès qu'un philosophe a reçu la demande R (ticket `t`), son horloge dépasse `t` (fusion de Lamport). Toutes les demandes qu'il fera ensuite auront un ticket plus grand que `t` : elles passeront après R.
- Seules les demandes déjà parties avant que R ne soit connue peuvent passer devant R. Il y en a un nombre fini (en pratique au plus une par philosophe), et chacune est servie en un temps fini (pas d'interblocage, repas de durée finie).
- Donc R mange après un nombre fini de repas des autres. L'attente est bornée : c'est une file d'attente équitable, ordonnée par tickets.

## 5. Traces réelles commentées

Déploiement réel : Eureka, moniteur et 5 philosophes, chacun dans sa JVM, HTTP entre eux. Réflexion 0 ms, repas 0 à 5 ms (stress). 1 509 repas, aucune violation sur le dashboard. Extrait des logs de P0 et P1 (en-têtes Spring retirés) :

```
P1 (log de P1, dans l'ordre)
18:21:53.377 P1 reçoit le jeton F1 de P0 (seq=568)
18:21:53.377 P1 détient les jetons de F1 et F2 : il mange
18:21:53.384 P1 a fini de manger : release diffusé                          (1)
18:21:53.384 P1 donne le jeton F2 à P2 (ts=16114, seq=570)                  (2)
18:21:53.387 P1 demande F1 et F2 avec le ticket ts=16138                    (3)
18:21:53.387 P1 reçoit la demande de P0 pour F0 et F1 (ts=16136)            (4)
18:21:53.387 P1 cède le jeton F1 à P0 : (ts=16136, P0) passe avant ma demande (ts=16138, P1)   (5)
18:21:53.397 P1 reçoit le jeton F2 de P2 (seq=571)

P0 (log de P0, dans l'ordre)
18:21:53.375 P0 donne le jeton F1 à P1 (ts=16101, seq=568)
18:21:53.386 P0 demande F0 et F1 avec le ticket ts=16136                    (6)
18:21:53.388 P0 reçoit la demande de P1 pour F1 et F2 (ts=16138)
18:21:53.389 P0 reçoit le jeton F1 de P1 (seq=569)                          (7)
18:21:53.393 P0 reçoit le jeton F0 de P4 (seq=570)
18:21:53.393 P0 détient les jetons de F0 et F1 : il mange
```

1. P1 finit son repas. Personne n'attend F1 à ce moment-là (P0 réfléchit), donc P1 la garde.
2. P2 attendait F2 : la règle la lui donne. `seq` passe de 569 à 570.
3. P1 a de nouveau faim. Son ticket : 16138. Il tient F1, il attend F2.
6. Au même moment (à 1 ms près), P0 prend le ticket 16136, avant d'avoir reçu la demande de P1 : les deux demandes **se croisent** sur le réseau. C'est la situation qui mènerait à l'interblocage.
4. et 5. P1 reçoit la demande de P0. 16136 < 16138 : P0 est plus prioritaire. P1 est affamé, mais il **cède** F1. Son ticket ne change pas.
7. P0 reçoit F1 (seq 569 : un transfert de plus), puis F0 de P4, et mange. P1 récupérera F1 à la fin du repas de P0.

Côté moniteur, l'ordre de Lamport est respecté : `P1 DONE lamport=16130` < `P0 EATING lamport=16146`.

Sur ces 1 509 repas, il n'y a eu que 2 cessions de ce type. En régime établi, quand un philosophe redemande, il a déjà reçu les demandes en attente : son ticket est plus récent, et la règle se contente de passer les jetons de celui qui a fini à celui qui attend. La cession n'est utile que quand deux demandes se croisent, mais c'est précisément le cas qui bloquerait tout sans elle.

Trace de résilience (P2 suspendu 20 s par `scripts/token-pause-demo.sh`, log de son voisin P1) :

```
18:19:16 INFO P1 donne le jeton F2 à P2 (ts=1150, seq=40)        F2 part chez P2... qui vient d'être suspendu
18:19:19 WARN Retry peer : essai 1 échoué (... /protocol/release": Read timed out), nouvel essai dans 200 ms
18:19:22 WARN Retry peer : essai 2 échoué (... Read timed out), nouvel essai dans 400 ms
18:19:26 WARN Circuit breaker peer-2 : State transition from CLOSED to OPEN
18:19:26 WARN P2 injoignable (... Read timed out) : ReleaseMessage remis en file          fallback
18:19:28 WARN P2 injoignable (CallNotPermittedException: CircuitBreaker 'peer-2' is OPEN ...) : ReleaseMessage remis en file
18:19:31 WARN Circuit breaker peer-2 : State transition from OPEN to HALF_OPEN
18:19:36 WARN Circuit breaker peer-2 : State transition from HALF_OPEN to OPEN              P2 toujours suspendu
                                                                   18:19:36 : P2 relancé (SIGCONT)
18:19:41 WARN Circuit breaker peer-2 : State transition from OPEN to HALF_OPEN
18:19:42 WARN Circuit breaker peer-2 : State transition from HALF_OPEN to CLOSED
18:19:42 INFO P1 reçoit le jeton F2 de P2 (seq=41)
18:19:42 INFO P1 mange (repas 21), fourchettes F1 et F2
```

Seul le circuit `peer-2` s'ouvre : P1 continue de parler normalement à P0 et P3. Les messages pour P2 ne sont pas perdus : ils attendent en tête de file et partent dès que le circuit se referme. 147 repas ont suivi dans les 30 s après la reprise.

## 6. Comparaison avec la version du TP (communication directe entre voisins)

Dans la version vue en TP, un philosophe ne parle qu'à ses deux voisins : il leur demande les fourchettes qu'il partage avec eux. Ici, conformément à la SPEC, la demande est diffusée à **tous** les autres. Mais en affectation NEIGHBOR, Fi n'est voulue que par Pi et P(i-1), donc **seuls les voisins échangent réellement des jetons**. Mesure sur la démo réelle de 50 repas (et identique sur 1 509 repas) :

| Jeton donné de -> à | P0->P1 | P1->P0 | P1->P2 | P2->P1 | P2->P3 | P3->P2 | P3->P4 | P4->P3 | P4->P0 | P0->P4 |
|---|---|---|---|---|---|---|---|---|---|---|
| Transferts (50 repas) | 9 | 10 | 9 | 9 | 9 | 10 | 9 | 10 | 9 | 10 |

Aucun jeton n'a circulé entre non-voisins (P0 et P2 par exemple). Les messages vers les non-voisins ne servent qu'à deux choses :
- **l'ordre global des tickets** : chacun fusionne les horloges de tout le monde, donc un ticket plus petit est vraiment une demande plus ancienne, partout sur la table. C'est ce qui donne l'équité mesurée (écart de 0 à 2 %) ;
- **l'affectation ROTATING** : là, le voisin change à chaque repas, et un jeton peut aller chez n'importe qui. La diffusion à tous est alors nécessaire.

| | Version TP (voisins) | Version TOKEN (diffusion) |
|---|---|---|
| Messages de demande par repas | 2 (aux deux voisins) | N - 1 (4 pour N = 5) |
| Messages de fin de repas | 0 à 2 | N - 1 |
| Jetons transférés | entre voisins | entre voisins en NEIGHBOR, n'importe qui en ROTATING |
| Priorité | locale (entre deux voisins) | globale (ticket de Lamport) |

## 7. Persistance des jetons (après le rendu)

Branche `ameliorations`. Code : [TokenStore.java](../philosopher-service/src/main/java/com/philosophers/philosopher/TokenStore.java), [JpaTokenStore.java](../philosopher-service/src/main/java/com/philosophers/philosopher/JpaTokenStore.java), entités `TokenEntity` et `PendingRequestEntity`, et le constructeur de `TokenNode`. Tests et mesures : [results/partie-3-3.md](results/partie-3-3.md).

### Le problème

Avant, un philosophe relancé (nouveau processus) repartait en croyant détenir Fi (`seq` 0), avec une file vide. Si le jeton de Fi vivait ailleurs, il y avait deux jetons pour Fi, donc une violation possible. Contre-épreuve mesurée (300 exécutions au hasard avec arrêts et redémarrages, sans base) : 297 exécutions dupliquent un jeton, 599 violations.

### Ce qui est sauvegardé, et quand

Chaque philosophe a sa base H2 sur fichier (`data/philosopher-N.mv.db` en local, le volume `philosopher-N-data` dans Docker), écrite avec Spring Data JPA comme au TP 5 :

| Table | Une ligne par | Contenu |
|---|---|---|
| `fork_tokens` | fourchette dont ce philosophe a vu passer le jeton | dernier `seq` connu, `status` = `HELD` (le jeton est ici) ou `IN_TRANSIT` (donné, avec le destinataire `sent_to`) |
| `pending_requests` | demande en attente connue | `requestId`, philosophe, ticket `ts`, fourchettes ; la sienne comprise |

Une seule règle : **on écrit avant d'agir**.

- Avant d'envoyer un jeton : la ligne passe `IN_TRANSIT` avec le nouveau `seq` (`giveToken`). Un arrêt juste après ne peut pas faire croire au philosophe relancé qu'il détient encore ce jeton.
- Avant de confirmer la réception d'un message : `ProtocolController` (HTTP) et `TokenInboxListener` (Kafka) attendent que le thread du protocole ait traité le message, donc écrit la base (`TokenNode.receive`). Une réponse 200 veut dire « reçu et écrit » ; en Kafka, l'offset n'est validé qu'après. Un jeton confirmé ne peut plus être perdu par un arrêt brutal du receveur.
- Avant de diffuser sa demande : elle est écrite. Elle reste dans la base jusqu'à la demande suivante (pas seulement jusqu'au repas, voir plus bas).

`WRITE_DELAY=0` dans l'URL de la base : par défaut H2 attend jusqu'à 500 ms avant d'écrire une transaction validée dans le fichier. Mesure : 50 insertions puis `Runtime.halt` (équivalent d'un `kill -9`), base rouverte **vide** (la table elle-même avait disparu) ; avec `WRITE_DELAY=0`, les 50 lignes sont là. Cela protège d'un arrêt brutal du processus (les écritures sont dans le système de fichiers), pas d'une coupure de courant (pas de `fsync` à chaque transaction).

### Au redémarrage

Le constructeur de `TokenNode` lit la base. Si elle est vide, c'est le tout premier démarrage : Pi détient Fi (`seq` 0) et l'écrit. Sinon :

1. **horloge** : elle repart au-dessus de tous les tickets connus (les demandes en attente, la sienne comprise). Les tickets de ses prochaines demandes passeront après les demandes déjà connues, comme avant l'arrêt ;
2. **jetons** : les `HELD` sont rechargés, les `IN_TRANSIT` sont **renvoyés** au destinataire avec le même `seq`. Le message était peut-être resté dans la file d'envoi, perdue avec le processus. S'il était déjà arrivé, le receveur l'ignore (`seq` <= dernier vu, lui aussi sauvegardé) ;
3. **demandes** : celles des autres sont remises dans la file ; pour la sienne (en cours à l'arrêt, ou déjà servie mais dont le release a pu se perdre), il **rediffuse le release**.

Le release porte maintenant le ticket `ts` de la demande terminée (`ReleaseMessage(requestId, from, ts, lamport)`). Un philosophe n'a qu'une demande à la fois et ses tickets sont croissants : à la réception d'un release de P, on retire aussi toutes les demandes de P de ticket `<= ts`. C'est ce qui nettoie une demande « fantôme » dont le release a été perdu.

### Deux erreurs trouvées par le test au hasard

`TokenPersistenceTest` arrête et relance n'importe quel philosophe à n'importe quel moment, 300 fois 400 étapes, et vérifie après chaque étape qu'aucune fourchette n'a deux jetons et que deux voisins ne mangent pas ensemble. Il a trouvé deux erreurs dans ma première version, avant toute démo :

- **Demande fantôme.** Au redémarrage, je supprimais de la base la demande dont je rediffusais le release. Un second arrêt brutal avant la livraison de ce release laissait la demande chez les autres pour toujours. Résultat observé : le jeton F2 faisait des allers-retours entre P1 et P2 (seq au-delà de 100 000), chacun croyant l'autre plus prioritaire. Correction : la demande reste dans la base jusqu'à la suivante, et chaque redémarrage rediffuse son release.
- **Une règle de nettoyage fausse.** J'avais d'abord nettoyé les demandes de ticket inférieur à l'**horloge** du release. Or le ticket d'une nouvelle demande est pris dans le thread du philosophe, parfois avant que le thread du protocole ait traité la fin du repas précédent : l'horloge du release pouvait dépasser le ticket de la demande suivante et la supprimer. Les tests existants l'ont montré tout de suite (interblocage, 0 repas sur 200). Correction : comparer au ticket de la demande terminée, transporté dans le release.

### Ce que la persistance ne règle pas

- **Arrêt définitif** : un philosophe qui ne redémarre jamais (ou dont le disque est perdu) emporte ses jetons. Il faudrait les régénérer (détection de panne, puis élection), hors périmètre.
- **Le moniteur** : si un philosophe est tué en mangeant, le moniteur ne reçoit jamais son `DONE`. Il le croit toujours en train de manger et signalera une violation quand un voisin mangera avec la fourchette rendue au redémarrage. C'est une fausse violation (le protocole est correct : les jetons repartent au redémarrage), mais le moniteur n'a aucun moyen de savoir que le philosophe est mort. Les démos arrêtent donc P2 quand il réfléchit.
- **Les `requestId` déjà servis** ne sont pas sauvegardés. Ils servent à ignorer une demande qui arrive après son release ; cela ne peut pas arriver après un redémarrage parce que chaque expéditeur envoie dans l'ordre (une file par voisin en HTTP, une partition en Kafka) et réessaie le même message avant de passer au suivant.
- **Le coût** : une écriture par message reçu et par jeton envoyé, dans le thread du protocole. Négligeable aux vitesses de la démo (repas de 1 à 2 s).
- Le compteur de repas (`philosopher.meals`) repart de 1 au redémarrage.

## 8. Limites

- **Arrêt définitif du détenteur d'un jeton : le jeton est perdu.** Ses voisins qui ont besoin de cette fourchette attendent pour toujours, et, comme les demandes plus récentes passent derrière les leurs, toute la table peut finir par s'arrêter. Rien dans le protocole ne régénère un jeton (il faudrait détecter la perte, puis élire celui qui le recrée, hors périmètre). Un arrêt suivi d'un redémarrage, même brutal (`kill -9`), est maintenant sans danger : voir la section 7.
- ~~**Redémarrage avec un état neuf.**~~ **Corrigé après le rendu** (section 7). Avant : un philosophe relancé repartait en croyant détenir Fi (seq 0) avec une file vide ; si le jeton de Fi était vivant ailleurs, il y avait deux jetons, donc une violation possible. Maintenant, il recharge ses jetons, leurs `seq` et l'état `IN_TRANSIT` depuis H2 : jamais deux jetons pour une fourchette sur 300 exécutions avec arrêts brutaux au hasard (297 sur 300 sans la base).
- **Un philosophe bloqué ralentit toute la table, pas seulement ses voisins.** Pendant la pause de 20 s de P2, un seul repas a été servi sur toute la table. Cela s'explique par la règle : le jeton F2 était en route vers P2, donc P1 attend F2 ; sa demande est ancienne, il garde F1 (il ne la cède qu'à plus ancien que lui) ; P0 attend alors F1, et ainsi de suite autour de la table. L'ordre strict a ce prix.
- **Les pertes de messages retardent l'équité.** Avec 30 % de pertes (profil `chaos`), tout le monde mange et il n'y a aucune violation, mais une demande retardée n'est pas encore connue des autres et ne peut donc pas être prioritaire : par moments, un philosophe enchaîne les repas pendant que ses voisins attendent. L'absence de famine suppose que les messages finissent par arriver.
- **Coût de la diffusion.** Chaque repas coûte (N - 1) demandes + (N - 1) releases + environ 2 jetons, soit 10 messages pour N = 5, et la charge totale par tour de table croît comme N². Dans la version entre voisins, ce coût reste constant par philosophe.
- **Débit plus faible que LOCKED (effet de convoi).** Pour être équitable, un philosophe prioritaire garde un jeton qu'il ne peut pas encore utiliser, et son voisin moins prioritaire attend alors que sa fourchette est libre. Mesure (3 s de repas sans fin, mêmes réglages) : environ 60 repas par philosophe en TOKEN contre environ 125 en LOCKED, avec un écart entre philosophes de 0 à 2 % contre 7 à 20 %. Après le rendu, avec une JVM chauffée : TOKEN sert soit environ 105 à 120 repas par philosophe, soit environ 60, selon que l'ordre des demandes laisse deux philosophes manger ensemble ou forme une chaîne (même phénomène pour le superviseur équitable, voir [results/parties-2-3.md](results/parties-2-3.md)).
- **Petites limites d'implémentation** : la liste des `requestId` servis grandit d'une entrée par repas (quelques Ko pour des milliers de repas) ; le dashboard lit les philosophes l'un après l'autre, donc un jeton en plein transfert peut apparaître "en transit" (ou chez deux philosophes : on affiche alors le plus grand `seq`, le plus récent).

## Ce que je dois savoir expliquer

- **Le principe en une phrase** : chaque fourchette a un jeton unique ; on demande à tout le monde avec un ticket de Lamport ; un jeton qui ne sert pas à un repas va au ticket le plus petit qui le veut.
- **Pourquoi un ticket de Lamport et pas l'heure réelle ?** Les horloges des machines ne sont pas synchronisées. Lamport donne un ordre cohérent avec la causalité : si j'ai reçu ta demande avant de faire la mienne, mon ticket est forcément plus grand que le tien. Le numéro du philosophe départage les tickets égaux, ce qui donne un **ordre total** : tout le monde classe les demandes de la même façon.
- **Pourquoi ça ne se bloque pas ?** Parce qu'un philosophe affamé rend un jeton à une demande plus ancienne : on casse la condition de Coffman "pas de réquisition". Dans tout cercle d'attente, la demande la plus ancienne reçoit les jetons de tous les autres. Exemple N = 3 : P1 rend F1 à P0.
- **Pourquoi un philosophe qui mange ne cède jamais ?** Sinon on perdrait l'exclusion mutuelle : il utilise ses fourchettes. Il cède à la fin du repas, à la demande la plus prioritaire.
- **Pourquoi pas de famine ?** On garde son ticket. Dès qu'on a reçu une demande, nos propres demandes suivantes ont un ticket plus grand. Une demande voit donc passer devant elle un nombre fini de demandes, puis elle est la plus ancienne et mange.
- **Différence avec LOCKED** : LOCKED garantit la sûreté avec un verrou central, mais celui qui redemande au bon moment gagne (écart de 7 à 20 %). TOKEN n'a pas de point central et sert les demandes dans l'ordre des tickets (écart de 0 à 2 %), au prix de plus de messages et d'un débit plus faible.
- **Pourquoi une BlockingQueue et un seul thread ?** Les messages arrivent en parallèle (plusieurs threads HTTP). Si chacun modifiait l'état, il faudrait des verrous partout. Ici, un seul thread applique tout, dans l'ordre d'arrivée : c'est simple et sans course.
- **requestId et seq** : un retry peut renvoyer un message déjà arrivé (la réponse s'est perdue, pas la requête). `requestId` évite d'ajouter deux fois une demande ; `seq` évite qu'un vieux jeton dupliqué devienne un deuxième jeton.
- **Résilience** : `@Retry` réessaie 3 fois (200 ms, 400 ms) ; `@CircuitBreaker` par voisin arrête d'appeler un voisin en panne sans gêner les autres ; le fallback remet le message en file, il partira plus tard. Rien n'est perdu tant que le processus survit.
- **"en transit" sur le dashboard** : le jeton a quitté un philosophe et n'est pas encore arrivé chez l'autre (ou il est chez un philosophe injoignable). `seq` compte les transferts.
- **La limite à citer** : si le philosophe qui tient un jeton meurt pour de bon, le jeton est perdu et ses voisins attendent pour toujours. Il faudrait un mécanisme de régénération (détection + élection), hors périmètre. S'il redémarre, même après un `kill -9`, il recharge ses jetons depuis H2 (après le rendu).
- **Persistance (après le rendu)** : on écrit avant d'agir. Un jeton passe `IN_TRANSIT` dans la base avant de partir ; un message n'est confirmé qu'une fois écrit. Au redémarrage : horloge au-dessus des tickets connus, jetons `HELD` rechargés, jetons `IN_TRANSIT` renvoyés (le doublon éventuel est ignoré grâce à `seq`), release de sa dernière demande rediffusé.
- **Voisins seulement ?** En NEIGHBOR, oui : les jetons ne circulent qu'entre voisins (mesuré). La diffusion à tous sert à l'ordre global des tickets et à l'affectation ROTATING.
