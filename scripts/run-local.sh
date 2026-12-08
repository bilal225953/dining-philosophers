#!/usr/bin/env bash
# Lance en local : Eureka, le moniteur, le superviseur (si le mode en a besoin) et 5 philosophes.
#
# Usage : ./scripts/run-local.sh [mode] [transport] [options passées à chaque philosophe]
#   spoiled (défaut) : partie 1, pas de superviseur, chevauchements attendus
#   naive            : partie 2, scénario d'interblocage (pause de 1,5 s entre les deux fourchettes)
#   unsafe           : partie 3.1, take-pair sans verrou (200 ms entre vérifier et réserver)
#   locked           : partie 3.2, take-pair avec verrou, aucune violation
#   fair             : superviseur équitable (verrou équitable + file servie dans l'ordre d'arrivée)
#   token            : partie 3.3, protocole à jetons entre philosophes, sans superviseur
#                      (jetons sauvegardés dans data/philosopher-N, effacé à chaque lancement)
#   chaos            : token + profil Spring "chaos" : routes /admin/latency et /admin/drop-rate
#                      (démo : ./scripts/chaos-demo.sh dans un second terminal)
# Transport (deuxième paramètre, défaut http) :
#   http             appels REST entre les services
#   kafka            événements, requêtes au superviseur et messages TOKEN passent par Kafka.
#                    Kafka doit tourner : docker compose -f docker-compose.kafka.yml up -d
# Exemples :
#   ./scripts/run-local.sh token kafka
#   ./scripts/run-local.sh locked
#   ./scripts/run-local.sh naive --philosopher.naive-pause-ms=0    (naive sans la pause)
#   ./scripts/run-local.sh locked --philosopher.meals=0             (sans fin, pour la démo de résilience)
#   ./scripts/run-local.sh token --forks.assignment=ROTATING        (le voisin change à chaque repas)
#   ./scripts/run-local.sh token --forks.assignment=LEAST_CONTENDED (seconde fourchette la moins demandée)
#   ./scripts/run-local.sh token --philosopher.meals=0              (puis ./scripts/token-restart-demo.sh)
# Ctrl+C arrête tous les services.

set -euo pipefail
cd "$(dirname "$0")/.."

COUNT=5
LOGS=logs
mkdir -p "$LOGS"

MODE=spoiled
case "${1:-}" in
    spoiled|naive|unsafe|locked|fair|token|chaos) MODE=$1; shift ;;
esac

TRANSPORT=http
case "${1:-}" in
    http|kafka) TRANSPORT=$1; shift ;;
esac

SUPERVISOR_OPTS=()
MONITOR_OPTS=()
case "$MODE" in
    spoiled)
        PHILOSOPHER_OPTS=(--philosopher.mode=SPOILED) ;;
    naive)
        # Interblocage visible : chacun prend sa 1re fourchette, puis attend 1,5 s avant la 2e.
        # Pendant ce temps ses voisins prennent aussi leur 1re fourchette, et plus personne ne peut finir.
        SUPERVISOR_OPTS=(--supervisor.mode=naive)
        PHILOSOPHER_OPTS=(--philosopher.mode=NAIVE --philosopher.naive-pause-ms=1500
                          --philosopher.think-ms.min=0 --philosopher.think-ms.max=500) ;;
    unsafe)
        SUPERVISOR_OPTS=(--supervisor.mode=unsafe --supervisor.unsafe-delay-ms=200)
        PHILOSOPHER_OPTS=(--philosopher.mode=UNSAFE) ;;
    locked)
        SUPERVISOR_OPTS=(--supervisor.mode=locked)
        PHILOSOPHER_OPTS=(--philosopher.mode=LOCKED) ;;
    fair)
        SUPERVISOR_OPTS=(--supervisor.mode=fair)
        PHILOSOPHER_OPTS=(--philosopher.mode=FAIR) ;;
    token)
        # pas de superviseur : les philosophes s'échangent les jetons des fourchettes
        PHILOSOPHER_OPTS=(--philosopher.mode=TOKEN) ;;
    chaos)
        # token, plus les routes d'injection de pannes (pertes, latence) sur chaque philosophe
        PHILOSOPHER_OPTS=(--philosopher.mode=TOKEN --spring.profiles.active=chaos) ;;
esac

# Mode TOKEN : chaque philosophe recharge ses jetons depuis data/philosopher-N au démarrage. Un nouveau
# lancement repart de zéro pour tout le monde : on efface les bases du lancement précédent.
rm -rf data

if [ "$TRANSPORT" = kafka ]; then
    if ! nc -z localhost 9092 2>/dev/null; then
        echo "Kafka ne répond pas sur localhost:9092. Lancez-le d'abord :" >&2
        echo "  docker compose -f docker-compose.kafka.yml up -d" >&2
        exit 1
    fi
    # Kafka garde les messages : ceux d'un lancement précédent (jetons, requêtes en vol) fausseraient
    # celui-ci, car l'état des philosophes, lui, repart de zéro. On repart de topics vides.
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
        --delete --topic 'philosopher-.*|fork-.*' > /dev/null 2>&1 || true
    for _ in $(seq 1 30); do
        docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null \
            | grep -qE '^(philosopher-|fork-)' || break
        sleep 1
    done
    MONITOR_OPTS=(--monitor.transport=KAFKA)
    SUPERVISOR_OPTS+=(--supervisor.transport=KAFKA)
    PHILOSOPHER_OPTS+=(--philosopher.transport=KAFKA)
fi

echo "Mode : $MODE, transport : $TRANSPORT"
echo "Compilation..."
./mvnw -q -DskipTests package

PIDS=()
stop_all() {
    echo
    echo "Arrêt des services..."
    kill "${PIDS[@]}" 2>/dev/null || true
    # superviseur relancé par scripts/resilience-demo.sh, philosophe relancé par scripts/token-restart-demo.sh
    for pidfile in "$LOGS"/*.pid; do
        [ -f "$pidfile" ] || continue
        kill "$(cat "$pidfile")" 2>/dev/null || true
        rm -f "$pidfile"
    done
    wait 2>/dev/null || true
}
trap stop_all EXIT INT TERM

# Attend qu'une URL réponde (maximum 90 secondes)
wait_for() {
    local name=$1 url=$2
    for _ in $(seq 1 90); do
        if curl -sf -o /dev/null "$url"; then
            echo "$name prêt"
            return
        fi
        sleep 1
    done
    echo "$name n'a pas démarré, voir $LOGS/" >&2
    exit 1
}

start() {
    local name=$1
    shift
    java -Xmx256m -jar "$@" > "$LOGS/$name.log" 2>&1 &
    PIDS+=($!)
}

start eureka discovery-server/target/discovery-server-1.0.0-SNAPSHOT.jar
wait_for "Eureka" http://localhost:8761/

start monitor monitor-service/target/monitor-service-1.0.0-SNAPSHOT-exec.jar ${MONITOR_OPTS[@]+"${MONITOR_OPTS[@]}"}
wait_for "Moniteur" http://localhost:8090/

if [ "$MODE" != spoiled ] && [ "$MODE" != token ] && [ "$MODE" != chaos ]; then
    start supervisor supervisor-service/target/supervisor-service-1.0.0-SNAPSHOT-exec.jar \
        --supervisor.count="$COUNT" "${SUPERVISOR_OPTS[@]}"
    wait_for "Superviseur ($MODE)" http://localhost:8080/forks
fi

for id in $(seq 0 $((COUNT - 1))); do
    start "philosopher-$id" philosopher-service/target/philosopher-service-1.0.0-SNAPSHOT.jar \
        --philosopher.id="$id" --philosopher.count="$COUNT" --server.port=$((8100 + id)) \
        "${PHILOSOPHER_OPTS[@]}" "$@"
done

echo
echo "Dashboard : http://localhost:8090"
echo "Eureka    : http://localhost:8761"
if [ "$MODE" = token ] || [ "$MODE" = chaos ]; then
    echo "État d'un philosophe : http://localhost:8100/protocol/state (jetons, demande, file)"
    if [ "$MODE" = chaos ]; then
        echo "Pannes    : ./scripts/chaos-demo.sh (ou curl -X POST 'localhost:8102/admin/drop-rate?p=0.3')"
    fi
elif [ "$MODE" != spoiled ]; then
    echo "Superviseur : http://localhost:8080/forks"
fi
if [ "$TRANSPORT" = kafka ]; then
    echo "Kafka     : localhost:9092 (topics : docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list)"
fi
echo "Logs      : $LOGS/ (par exemple : tail -f $LOGS/philosopher-0.log)"
echo "Ctrl+C pour tout arrêter."
wait
