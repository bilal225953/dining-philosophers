#!/usr/bin/env bash
# Démo de résilience (Resilience4j) : arrête le superviseur, attend, puis le relance.
# À lancer dans un second terminal pendant que ./scripts/run-local.sh locked --philosopher.meals=0 tourne.
#
# Usage : ./scripts/resilience-demo.sh [secondes d'arrêt, défaut 30]
# Le superviseur relancé est arrêté par le Ctrl+C de run-local.sh.

set -euo pipefail
cd "$(dirname "$0")/.."

DOWN_SECONDS=${1:-30}
LOGS=logs
JAR=supervisor-service/target/supervisor-service-1.0.0-SNAPSHOT-exec.jar

PID=$(lsof -ti tcp:8080 -sTCP:LISTEN || true)
if [ -z "$PID" ]; then
    echo "Aucun superviseur sur le port 8080 : lancer d'abord ./scripts/run-local.sh locked --philosopher.meals=0" >&2
    exit 1
fi
MODE=$(curl -sf http://localhost:8080/forks | sed 's/.*"mode":"\([a-z]*\)".*/\1/')

# numéro de ligne du log de P0 au moment de l'arrêt, pour ne montrer que la suite
START_LINE=$(($(wc -l < "$LOGS/philosopher-0.log") + 1))

echo "$(date +%H:%M:%S) Arrêt du superviseur (pid $PID, mode $MODE)"
kill "$PID"
echo "Superviseur arrêté pendant $DOWN_SECONDS s. Pendant ce temps : tail -f $LOGS/philosopher-0.log"
sleep "$DOWN_SECONDS"

echo "$(date +%H:%M:%S) Redémarrage du superviseur (mode $MODE)"
java -Xmx256m -jar "$JAR" --supervisor.mode="$MODE" > "$LOGS/supervisor-restarted.log" 2>&1 &
echo $! > "$LOGS/supervisor.pid"
for _ in $(seq 1 60); do
    curl -sf -o /dev/null http://localhost:8080/forks && break
    sleep 1
done
echo "$(date +%H:%M:%S) Superviseur de nouveau prêt. On laisse 30 s aux philosophes pour reprendre."
sleep 30

echo
echo "===== Ce que montrent les logs de P0 depuis l'arrêt ====="
# on retire l'en-tête Spring (date, pid, thread) pour garder des lignes lisibles
tail -n +"$START_LINE" "$LOGS/philosopher-0.log" \
    | grep -E "Retry|Circuit breaker|indisponible|mange" \
    | sed -E 's/^[0-9-]+T([0-9:]+)\.[0-9]+.*(INFO|WARN)[^:]*: /\1 \2 /' | cut -c1-160 | tail -40 || true
echo
echo "Repas commencés après le redémarrage (superviseur relancé) :"
grep -c "prend" "$LOGS/supervisor-restarted.log" || true
