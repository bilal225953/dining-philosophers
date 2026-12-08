#!/usr/bin/env bash
# Démo d'injection de pannes en mode TOKEN : chaque philosophe perd une part des messages qu'il reçoit
# (et peut ajouter de la latence). On laisse tourner, puis on montre que la table mange toujours, que les
# pertes ont été rattrapées (retry, doublons ignorés) et qu'il n'y a aucune violation.
#
# À lancer dans un second terminal pendant que tourne :
#   ./scripts/run-local.sh chaos --philosopher.meals=0
# ou, tout dans Docker :
#   MODE=token PROFILES=chaos MEALS=0 docker compose up -d --build
#   DOCKER=1 ./scripts/chaos-demo.sh
#
# Usage : ./scripts/chaos-demo.sh [taux de perte, défaut 0.3] [latence en ms, défaut 0] [durée en s, défaut 30]
# Les pertes et la latence sont remises à 0 à la fin (et sur Ctrl+C).

set -euo pipefail
cd "$(dirname "$0")/.."

DROP=${1:-0.3}
LATENCY=${2:-0}
DURATION=${3:-30}
DOCKER=${DOCKER:-0}
COUNT=5

# route d'administration d'un philosophe : admin <id> <GET|POST> <chemin>
admin() {
    if [ "$DOCKER" = 1 ]; then
        docker compose exec -T "philosopher-$1" curl -sf -X "$2" "http://localhost:8100$3"
    else
        curl -sf -X "$2" "http://localhost:$((8100 + $1))$3"
    fi
}

log_of() {
    if [ "$DOCKER" = 1 ]; then
        docker compose logs --no-color "philosopher-$1" 2>/dev/null
    else
        cat "logs/philosopher-$1.log"
    fi
}

# total, sur les 5 philosophes, des lignes de log qui contiennent le texte donné
count_in_logs() {
    local total=0 n id
    for id in $(seq 0 $((COUNT - 1))); do
        n=$(log_of "$id" | grep -c "$1" || true)
        total=$((total + n))
    done
    echo "$total"
}

dashboard() {
    curl -sf http://localhost:8090/ || true
}

meals() {
    dashboard | grep -o '[0-9]* repas commencés' | grep -o '^[0-9]*' || echo 0
}

violations() {
    local page
    page=$(dashboard)
    if grep -q 'Aucune violation' <<< "$page"; then
        echo 0
    else
        grep -o '[0-9]* violation(s)' <<< "$page" | grep -o '^[0-9]*' || echo "?"
    fi
}

# valeur d'un champ numérique dans la réponse JSON de /admin/chaos
field() {
    grep -o "\"$2\":[0-9.]*" <<< "$1" | cut -d: -f2
}

set_chaos() {
    local id
    for id in $(seq 0 $((COUNT - 1))); do
        admin "$id" POST "/admin/drop-rate?p=$1" > /dev/null
        admin "$id" POST "/admin/latency?ms=$2" > /dev/null
    done
}

for id in $(seq 0 $((COUNT - 1))); do
    if ! admin "$id" GET /admin/chaos > /dev/null 2>&1; then
        echo "P$id ne répond pas sur /admin/chaos : le profil chaos est-il actif ?" >&2
        echo "  local  : ./scripts/run-local.sh chaos --philosopher.meals=0" >&2
        echo "  Docker : MODE=token PROFILES=chaos MEALS=0 docker compose up -d --build, puis DOCKER=1 $0" >&2
        exit 1
    fi
done

# compteurs de /admin/chaos (cumulés depuis le démarrage de chaque philosophe) : on garde ceux d'avant
declare -a R0 L0 P0
for id in $(seq 0 $((COUNT - 1))); do
    state=$(admin "$id" GET /admin/chaos)
    R0[$id]=$(field "$state" received); L0[$id]=$(field "$state" lostRequests); P0[$id]=$(field "$state" lostReplies)
done
BEFORE_MEALS=$(meals)
BEFORE_DUPLICATES=$(count_in_logs "déjà vu, ignoré")
BEFORE_RETRIES=$(count_in_logs "Retry peer : essai")
echo "Avant : $BEFORE_MEALS repas commencés, $(violations) violation(s)"

trap 'set_chaos 0 0 || true' EXIT
set_chaos "$DROP" "$LATENCY"
echo "$(date +%H:%M:%S) Chaos sur les 5 philosophes : perte $DROP, latence $LATENCY ms, pendant $DURATION s"
for ((t = 5; t <= DURATION; t += 5)); do
    sleep 5
    echo "  +${t} s : $(( $(meals) - BEFORE_MEALS )) repas pendant le chaos, $(violations) violation(s)"
done
set_chaos 0 0
trap - EXIT
echo "$(date +%H:%M:%S) Chaos arrêté (perte 0, latence 0)"

echo
echo "===== Bilan de la démo, par philosophe (compteurs de /admin/chaos) ====="
RECEIVED=0; LOST=0; REPLIES=0
for id in $(seq 0 $((COUNT - 1))); do
    state=$(admin "$id" GET /admin/chaos)
    r=$(( $(field "$state" received) - R0[id] ))
    l=$(( $(field "$state" lostRequests) - L0[id] ))
    p=$(( $(field "$state" lostReplies) - P0[id] ))
    echo "P$id : $r messages reçus, $l perdus avant traitement, $p réponses perdues (message traité, renvoyé en double)"
    RECEIVED=$((RECEIVED + r)); LOST=$((LOST + l)); REPLIES=$((REPLIES + p))
done
echo
echo "Total : $RECEIVED messages reçus, $LOST perdus, $REPLIES réponses perdues ($(( 100 * (LOST + REPLIES) / (RECEIVED > 0 ? RECEIVED : 1) )) %)"
echo "Nouveaux essais (Retry peer) pendant la démo : $(( $(count_in_logs "Retry peer : essai") - BEFORE_RETRIES ))"
echo "Jetons reçus en double et ignorés (seq déjà vu) : $(( $(count_in_logs "déjà vu, ignoré") - BEFORE_DUPLICATES ))"
echo "Repas commencés pendant la démo : $(( $(meals) - BEFORE_MEALS )), violations : $(violations)"
