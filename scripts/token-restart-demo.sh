#!/usr/bin/env bash
# Démo de la persistance des jetons en mode TOKEN : arrête brutalement P2 juste après qu'il a donné son
# jeton F2 (kill -9 : rien n'est fermé proprement), montre ce que sa base H2 a gardé, puis le relance.
# P2 relancé recharge son état : il sait que F2 est parti chez son voisin, il ne recrée pas de jeton.
#
# À lancer dans un second terminal pendant que ./scripts/run-local.sh token --philosopher.meals=0 tourne.
#
# Usage : ./scripts/token-restart-demo.sh [secondes d'arrêt, défaut 10] [signal, défaut KILL (ou TERM)]
# Variables : PHILOSOPHER (défaut 2), LOGS (défaut logs). Le philosophe relancé est arrêté par le Ctrl+C
# de run-local.sh.

set -euo pipefail
cd "$(dirname "$0")/.."

DOWN_SECONDS=${1:-10}
SIGNAL=${2:-KILL}
PHILOSOPHER=${PHILOSOPHER:-2}
LOGS=${LOGS:-logs}
PORT=$((8100 + PHILOSOPHER))
COUNT=5

state() {
    curl -sf "http://localhost:$1/protocol/state"
}

# jetons détenus, par exemple {"2":14,"3":9}
tokens() {
    grep -o '"tokens":{[^}]*}' <<< "$1" | cut -d: -f2-
}

meals() {
    curl -sf http://localhost:8090/ | grep -o '[0-9]* repas commencés' | grep -o '^[0-9]*' || echo 0
}

violations() {
    local page
    page=$(curl -sf http://localhost:8090/ || true)
    if grep -q 'Aucune violation' <<< "$page"; then
        echo 0
    else
        grep -o '[0-9]* violation(s)' <<< "$page" | grep -o '^[0-9]*' || echo "?"
    fi
}

# lit la table fork_tokens dans le fichier H2 du philosophe arrêté (avec le jar H2 du dépôt Maven local)
show_database() {
    local h2
    h2=$(ls "$HOME"/.m2/repository/com/h2database/h2/*/h2-*.jar 2>/dev/null | tail -1 || true)
    if [ -z "$h2" ]; then
        echo "(jar H2 introuvable dans ~/.m2 : table non affichée)"
        return
    fi
    java -cp "$h2" org.h2.tools.Shell -url "jdbc:h2:file:./data/philosopher-$PHILOSOPHER" \
        -sql "select fork_id, seq, status, sent_to from fork_tokens order by fork_id" 2>&1 | sed 's/^/    /'
}

PID=$(lsof -ti tcp:$PORT -sTCP:LISTEN || true)
if [ -z "$PID" ] || ! state $PORT > /dev/null; then
    echo "Aucun philosophe TOKEN P$PHILOSOPHER sur le port $PORT :" \
         "lancer d'abord ./scripts/run-local.sh token --philosopher.meals=0" >&2
    exit 1
fi
COMMAND=$(ps -ww -o command= -p "$PID")

echo "$(date +%H:%M:%S) On attend que P$PHILOSOPHER réfléchisse après avoir donné son jeton F$PHILOSOPHER..."
for _ in $(seq 1 3000); do
    s=$(state $PORT || true)
    if grep -q '"state":"THINKING"' <<< "$s" && ! grep -q "\"$PHILOSOPHER\":" <<< "$(tokens "$s")"; then
        break
    fi
    sleep 0.01
done
kill -"$SIGNAL" "$PID"
echo "$(date +%H:%M:%S) P$PHILOSOPHER arrêté (kill -$SIGNAL, pid $PID). Ses jetons juste avant : $(tokens "$s")"
sleep 1
echo "Ce que sa base H2 (data/philosopher-$PHILOSOPHER) a gardé :"
show_database

BEFORE=$(meals)
sleep "$DOWN_SECONDS"
echo "$(date +%H:%M:%S) Repas commencés pendant l'arrêt : $(( $(meals) - BEFORE ))"

START_LINE=$(($(wc -l < "$LOGS/philosopher-$PHILOSOPHER.log") + 1))
# même ligne de commande qu'avant : même port, même identifiant, même base
nohup $COMMAND >> "$LOGS/philosopher-$PHILOSOPHER.log" 2>&1 &
echo $! > "$LOGS/philosopher-$PHILOSOPHER.pid"
for _ in $(seq 1 60); do
    state $PORT > /dev/null 2>&1 && break
    sleep 1
done
echo "$(date +%H:%M:%S) P$PHILOSOPHER relancé (pid $(cat "$LOGS/philosopher-$PHILOSOPHER.pid")). Ses jetons au redémarrage : $(tokens "$(state $PORT)")"
tail -n +"$START_LINE" "$LOGS/philosopher-$PHILOSOPHER.log" \
    | grep -E "redémarre avec|renvoie le jeton" \
    | sed -E 's/^[0-9-]+T([0-9:]+)\.[0-9]+.*(INFO|WARN)[^:]*: /\1 \2 /' | cut -c1-170 || true

BEFORE=$(meals)
echo "On laisse 20 s à la table..."
sleep 20
echo "Repas commencés dans les 20 s après le redémarrage : $(( $(meals) - BEFORE )), violations : $(violations)"

echo
# Les états sont lus l'un après l'autre : un jeton en plein transfert peut apparaître chez l'ancien et le
# nouveau détenteur (seq qui se suivent), ou chez personne. On relit jusqu'à un instantané cohérent.
holders_once() {
    local states=() id fork line ok=1
    for id in $(seq 0 $((COUNT - 1))); do
        states+=("$(tokens "$(state $((8100 + id)) || true)")")
    done
    for fork in $(seq 0 $((COUNT - 1))); do
        line=""
        n=0
        for id in $(seq 0 $((COUNT - 1))); do
            s=$(grep -o "\"$fork\":[0-9]*" <<< "${states[$id]}" | cut -d: -f2 || true)
            if [ -n "$s" ]; then
                line="$line P$id (seq $s)"
                n=$((n + 1))
            fi
        done
        [ "$n" -eq 1 ] || ok=0
        echo "  F$fork :${line:- en transit}"
    done
    return $((1 - ok))
}
for attempt in 1 2 3 4 5; do
    if snapshot=$(holders_once); then
        echo "Détenteurs des jetons (un seul par fourchette) :"
        echo "$snapshot"
        exit 0
    fi
    sleep 0.2
done
echo "Détenteurs des jetons (lus pendant des transferts : deux détenteurs aux seq qui se suivent = jeton en route) :"
echo "$snapshot"
