#!/usr/bin/env bash
# worker_scrape_dims.sh v1 - dimension job: clubs (per competition) then players (per club) for THIS worker's slice in .tm-control/dims_assignments.json.
# Called by worker_scrape_backfill.sh when the token DIMS is scheduled for today. Same scraper image, same rate rules as the games job: cooldown between requests,
# stop after CONSECUTIVE_FAIL_LIMIT failures in a row (throttle suspected), no retries, no proxies. Workers without a slice exit at once.
# Output: data/<COMP>/<LABEL>/clubs.jsonl, data/<COMP>/<LABEL>/players/<club_id>.jsonl (+ .stamp), data/<COMP>/<LABEL>/players.jsonl (concatenation).
# Env: ACCOUNT_ID DCARIBOU_IMAGE (required); DIMS_MAX_MIN=150 DIMS_COOLDOWN_S=20 DIMS_SEASON=2025 DIMS_CLUB_FRESH_DAYS=6 DIMS_PLAYER_FRESH_DAYS=28 CONSECUTIVE_FAIL_LIMIT=3
set -u
START=$(date -u +%s)
BUDGET=$(( ${DIMS_MAX_MIN:-150} * 60 ))
COOLDOWN=${DIMS_COOLDOWN_S:-20}
LABEL=${DIMS_SEASON:-2025}
CLUB_FRESH=$(( ${DIMS_CLUB_FRESH_DAYS:-6} * 86400 ))
PLAYER_FRESH=$(( ${DIMS_PLAYER_FRESH_DAYS:-28} * 86400 ))
FAIL_LIMIT=${CONSECUTIVE_FAIL_LIMIT:-3}
COMPS_JSONL=".tm-control/competitions_raw.jsonl"
DIMS=".tm-control/dims_assignments.json"

if ! [[ "$LABEL" =~ ^[0-9]{4}$ ]]; then echo "dims: bad DIMS_SEASON=$LABEL"; exit 2; fi
if [[ ! -s "$DIMS" || ! -s "$COMPS_JSONL" ]]; then echo "dims: no dims_assignments.json or competitions_raw.jsonl - nothing to do"; exit 0; fi
COMPS=$(python3 -c "
import json, os
a = json.load(open('$DIMS'))
print(' '.join(a.get('by_account', {}).get(os.environ['ACCOUNT_ID'], [])))
" 2>/dev/null)
if [[ -z "$COMPS" ]]; then echo "dims: no slice for account ${ACCOUNT_ID} - skip"; exit 0; fi
echo "=== dims: account=${ACCOUNT_ID} label=${LABEL} comps=$(echo "$COMPS" | wc -w) budget=$((BUDGET/60))min ==="

left() { echo $(( BUDGET - ( $(date -u +%s) - START ) )); }
fresh() { # stamp file, max age seconds -> 0 if fresh
    [[ -f "$1" ]] || return 1
    local t; t=$(cat "$1" 2>/dev/null || echo 0)
    (( $(date -u +%s) - t < $2 ))
}
comp_json() {
    python3 -c "
import json, sys
for line in open('${COMPS_JSONL}'):
    line = line.strip()
    if not line: continue
    try: o = json.loads(line)
    except ValueError: continue
    h = (o.get('href') or '').strip('/')
    if h.split('/')[-1].upper() == '$1'.upper():
        print(line); sys.exit(0)
sys.exit(1)
" 2>/dev/null
}

CONSEC=0; CLUBS_OK=0; CLUBS_FAIL=0; CLUBS_SKIP=0; PL_OK=0; PL_FAIL=0; PL_SKIP=0; ABORT=""

# ---- phase 1: clubs per competition
for COMP in $COMPS; do
    (( $(left) <= 0 )) && { ABORT="budget"; break; }
    (( CONSEC >= FAIL_LIMIT )) && { ABORT="throttle"; break; }
    D="data/${COMP}/${LABEL}"; mkdir -p "$D"
    if fresh "$D/clubs.stamp" "$CLUB_FRESH" && [[ -s "$D/clubs.jsonl" ]]; then CLUBS_SKIP=$((CLUBS_SKIP+1)); continue; fi
    CJ=$(comp_json "$COMP"); [[ -z "$CJ" ]] && { echo "  clubs ${COMP}: not in competitions_raw - skip"; continue; }
    if echo "$CJ" | docker run --rm -i -e CRAWLEE_MAX_USED_CPU_RATIO=1.0 -e CRAWLEE_MAX_USED_MEMORY_RATIO=1.0 "$DCARIBOU_IMAGE" python -m tfmkt clubs -s "$LABEL" > "$D/clubs.jsonl.tmp" 2> "$D/clubs.stderr.log"; then
        if [[ -s "$D/clubs.jsonl.tmp" ]]; then
            mv "$D/clubs.jsonl.tmp" "$D/clubs.jsonl"; rm -f "$D/clubs.stderr.log"; date -u +%s > "$D/clubs.stamp"
            echo "  clubs ${COMP}: $(wc -l < "$D/clubs.jsonl") rows"; CLUBS_OK=$((CLUBS_OK+1)); CONSEC=0
        else
            rm -f "$D/clubs.jsonl.tmp" "$D/clubs.stderr.log"; echo "  clubs ${COMP}: EMPTY (no clubs for this label)"; CLUBS_FAIL=$((CLUBS_FAIL+1))
        fi
    else
        echo "  clubs ${COMP}: FAILED"; tail -2 "$D/clubs.stderr.log" 2>/dev/null | sed 's/^/    /'
        rm -f "$D/clubs.jsonl.tmp"; CLUBS_FAIL=$((CLUBS_FAIL+1)); CONSEC=$((CONSEC+1))
    fi
    sleep "$COOLDOWN"
done

# ---- phase 2: players per club (rotation: clubs whose players stamp is older than PLAYER_FRESH, in assignment order)
if [[ -z "$ABORT" ]]; then
for COMP in $COMPS; do
    (( $(left) <= 0 )) && { ABORT="budget"; break; }
    (( CONSEC >= FAIL_LIMIT )) && { ABORT="throttle"; break; }
    D="data/${COMP}/${LABEL}"; [[ -s "$D/clubs.jsonl" ]] || continue
    mkdir -p "$D/players"; SPLIT=$(mktemp -d)
    python3 - "$D/clubs.jsonl" "$SPLIT" <<'PY'
import json, re, sys, os
src, out = sys.argv[1], sys.argv[2]
seen = set()
for line in open(src):
    line = line.strip()
    if not line: continue
    try: o = json.loads(line)
    except ValueError: continue
    m = re.search(r"/verein/(\d+)", (o.get("href") or ""))
    if not m or m.group(1) in seen: continue
    seen.add(m.group(1))
    open(os.path.join(out, m.group(1) + ".json"), "w").write(line + "\n")
PY
    for CF in "$SPLIT"/*.json; do
        [[ -e "$CF" ]] || continue
        CID=$(basename "$CF" .json)
        (( $(left) <= 0 )) && { ABORT="budget"; break; }
        (( CONSEC >= FAIL_LIMIT )) && { ABORT="throttle"; break; }
        if fresh "$D/players/${CID}.stamp" "$PLAYER_FRESH" && [[ -s "$D/players/${CID}.jsonl" ]]; then PL_SKIP=$((PL_SKIP+1)); continue; fi
        if docker run --rm -i -e CRAWLEE_MAX_USED_CPU_RATIO=1.0 -e CRAWLEE_MAX_USED_MEMORY_RATIO=1.0 "$DCARIBOU_IMAGE" python -m tfmkt players < "$CF" > "$D/players/${CID}.jsonl.tmp" 2> "$D/players/${CID}.stderr.log"; then
            if [[ -s "$D/players/${CID}.jsonl.tmp" ]]; then
                mv "$D/players/${CID}.jsonl.tmp" "$D/players/${CID}.jsonl"; rm -f "$D/players/${CID}.stderr.log"; date -u +%s > "$D/players/${CID}.stamp"
                PL_OK=$((PL_OK+1)); CONSEC=0
            else
                rm -f "$D/players/${CID}.jsonl.tmp" "$D/players/${CID}.stderr.log"; PL_FAIL=$((PL_FAIL+1))
            fi
        else
            echo "  players club ${CID} (${COMP}): FAILED"; tail -2 "$D/players/${CID}.stderr.log" 2>/dev/null | sed 's/^/    /'
            rm -f "$D/players/${CID}.jsonl.tmp"; PL_FAIL=$((PL_FAIL+1)); CONSEC=$((CONSEC+1))
        fi
        sleep "$COOLDOWN"
    done
    rm -rf "$SPLIT"
    if ls "$D"/players/*.jsonl >/dev/null 2>&1; then
        cat "$D"/players/*.jsonl > "$D/players.jsonl.tmp" && mv "$D/players.jsonl.tmp" "$D/players.jsonl"
    fi
    [[ -n "$ABORT" ]] && break
done
fi

echo "DIMS_SUMMARY account=${ACCOUNT_ID} clubs_ok=${CLUBS_OK} clubs_skip=${CLUBS_SKIP} clubs_fail=${CLUBS_FAIL} players_clubs_ok=${PL_OK} players_clubs_skip=${PL_SKIP} players_clubs_fail=${PL_FAIL} abort=${ABORT:-none} elapsed_min=$(( ( $(date -u +%s) - START ) / 60 ))"
exit 0
