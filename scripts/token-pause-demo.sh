#!/usr/bin/env bash
# Démo de résilience en mode TOKEN : suspend un philosophe (SIGSTOP), attend, puis le relance (SIGCONT).
# À lancer dans un second terminal pendant que ./scripts/run-local.sh token --philosopher.meals=0 tourne.
#
# Le processus suspendu garde son état (jetons, file, horloge) : c'est un arrêt temporaire.
# Pendant la pause, ses voisins voient des délais dépassés : retry, puis circuit ouvert, puis fallback
# (le message est remis en file). À la reprise, les messages en attente partent et tout repart.
#
# Usage : ./scripts/token-pause-demo.sh [secondes de pause, défaut 20]
# Variables : PHILOSOPHER (défaut 2), BASE_PORT (défaut 8100), LOGS (défaut logs)

set -euo pipefail
cd "$(dirname "$0")/.."

PAUSE_SECONDS=${1:-20}
PHILOSOPHER=${PHILOSOPHER:-2}
BASE_PORT=${BASE_PORT:-8100}
LOGS=${LOGS:-logs}
WATCHER=$(( (PHILOSOPHER + 4) % 5 ))   # le voisin de gauche, qui partage une fourchette avec lui

PID=$(lsof -ti tcp:$((BASE_PORT + PHILOSOPHER)) -sTCP:LISTEN || true)
if [ -z "$PID" ]; then
    echo "Aucun philosophe P$PHILOSOPHER sur le port $((BASE_PORT + PHILOSOPHER)) :" \
         "lancer d'abord ./scripts/run-local.sh token --philosopher.meals=0" >&2
    exit 1
fi

meals() {
    grep -c "mange (repas" "$LOGS/philosopher-$1.log" || true
}

START_LINE=$(($(wc -l < "$LOGS/philosopher-$WATCHER.log") + 1))
BEFORE=$(for i in 0 1 2 3 4; do meals $i; done | paste -sd+ - | bc)

echo "$(date +%H:%M:%S) P$PHILOSOPHER suspendu (SIGSTOP, pid $PID) pendant $PAUSE_SECONDS s"
kill -STOP "$PID"
sleep "$PAUSE_SECONDS"
DURING=$(for i in 0 1 2 3 4; do meals $i; done | paste -sd+ - | bc)
echo "$(date +%H:%M:%S) P$PHILOSOPHER relancé (SIGCONT). Repas servis pendant la pause : $((DURING - BEFORE))"
kill -CONT "$PID"

echo "On laisse 30 s pour la reprise..."
sleep 30
AFTER=$(for i in 0 1 2 3 4; do meals $i; done | paste -sd+ - | bc)
echo "Repas servis dans les 30 s après la reprise : $((AFTER - DURING))"
echo
echo "===== Log de P$WATCHER (voisin de P$PHILOSOPHER) depuis la pause ====="
tail -n +"$START_LINE" "$LOGS/philosopher-$WATCHER.log" \
    | grep -E "Retry|Circuit breaker|injoignable|mange \(|jeton" \
    | sed -E 's/^[0-9-]+T([0-9:]+)\.[0-9]+.*(INFO|WARN)[^:]*: /\1 \2 /' | cut -c1-170 | head -40 || true
