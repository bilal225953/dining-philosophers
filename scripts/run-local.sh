#!/usr/bin/env bash
# Lance en local : Eureka, le moniteur et 5 philosophes (ports 8100 à 8104).
# Usage : ./scripts/run-local.sh [options passées à chaque philosophe]
# Exemple : ./scripts/run-local.sh --philosopher.meals=3
# Ctrl+C arrête tous les services.

set -euo pipefail
cd "$(dirname "$0")/.."

COUNT=5
LOGS=logs
mkdir -p "$LOGS"

echo "Compilation..."
./mvnw -q -DskipTests package

PIDS=()
stop_all() {
    echo
    echo "Arrêt des services..."
    kill "${PIDS[@]}" 2>/dev/null || true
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

start monitor monitor-service/target/monitor-service-1.0.0-SNAPSHOT.jar
wait_for "Moniteur" http://localhost:8090/

for id in $(seq 0 $((COUNT - 1))); do
    start "philosopher-$id" philosopher-service/target/philosopher-service-1.0.0-SNAPSHOT.jar \
        --philosopher.id="$id" --philosopher.count="$COUNT" --server.port=$((8100 + id)) "$@"
done

echo
echo "Dashboard : http://localhost:8090"
echo "Eureka    : http://localhost:8761"
echo "Logs      : $LOGS/ (par exemple : tail -f $LOGS/philosopher-0.log)"
echo "Ctrl+C pour tout arrêter."
wait
