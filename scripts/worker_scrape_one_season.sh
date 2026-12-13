#!/usr/bin/env bash
# worker_scrape_daily.sh v4
# v4 changes (over v3):
#   - MAX_SECS now has 10-min buffer before GHA 360min hard kill
#   - break 2 equivalent not needed here (single loop)
#   - Everything else carried from v3 (set -e removed, date parser fixed,
#     elapsed_min computed in bash, rate-limit cascade abort)

set -u

START_EPOCH=$(date -u +%s)
# 10-min buffer: stop scraping before GHA SIGKILLs us at 360min
MAX_SECS=$(( ( ${MAX_MINUTES:-320} - 10 ) * 60 ))
COOLDOWN=${COMP_COOLDOWN_S:-30}
COMPS_JSONL=".tm-control/competitions_raw.jsonl"
CONSECUTIVE_FAIL_LIMIT=${CONSECUTIVE_FAIL_LIMIT:-3}
# EMPTY (exit 0, no rows) is normal for dead competitions; only a long streak suggests blocking (fix 2026-12-06)
# 0 = never abort on EMPTY (v3 fix 2026-12-07: a 15-streak stopped every worker before in-season comps). Set >0 only to test.
EMPTY_STREAK_LIMIT=${EMPTY_STREAK_LIMIT:-0}
RUN_ID=${GITHUB_RUN_ID:-manual-$(date -u +%Y%m%dT%H%M%SZ)}
MANIFEST_LEDGER=".tm-partitions-${RUN_ID}.tsv"
MANIFEST_PATH="data/_manifests/${ACCOUNT_ID}/${SEASON}/${RUN_ID}.json"
EMPTY_PARTITIONS=0
rm -f "$MANIFEST_LEDGER"
DIAG_PATH="data/_diag/${ACCOUNT_ID}/${RUN_ID}_${SEASON}.tsv"
mkdir -p "$(dirname "$DIAG_PATH")"
printf 'comp\tstatus\texit_code\tstderr_bytes\tstderr_flags\tstderr_tail\n' > "$DIAG_PATH"
trap 'rm -f "$MANIFEST_LEDGER"' EXIT

echo "=== daily scrape: account=${ACCOUNT_ID} season=${SEASON} ==="
echo "  budget: $((MAX_SECS / 60))min (MAX_MINUTES=${MAX_MINUTES:-320}, -10min buffer)"

if [[ ! -s "$COMPS_JSONL" ]]; then
    echo "FATAL: $COMPS_JSONL missing. Re-run discovery on tm-control."
    exit 0
fi
echo "competitions_raw: $(wc -l < "$COMPS_JSONL") entries"

COMPS=$(python3 -c "
import json, os
with open('.tm-control/assignments.json') as f:
    a = json.load(f)
print(' '.join(a['by_account'].get(os.environ['ACCOUNT_ID'], [])))
" 2>/dev/null)

if [[ -z "$COMPS" ]]; then
    echo "No competitions assigned to account ${ACCOUNT_ID}."
    exit 0
fi

COUNT=$(echo "$COMPS" | wc -w)
echo "Assigned: ${COUNT} competitions"

# diag_line comp status exit stderr_file : keep evidence before the stderr log is deleted (v3)
diag_line() {
    local st="$4" bytes=0 flags="" tail2=""
    if [[ -f "$st" ]]; then
        bytes=$(wc -c < "$st")
        flags=$(grep -o -E '(response_status_count/[0-9]+: [0-9]+|finish_reason[^,}]*|item_scraped_count[^,}]*|\b(403|429|503)\b|[Cc]aptcha|[Bb]locked|Forbidden)' "$st" 2>/dev/null | sort | uniq -c | head -8 | tr '\n' ';' | tr '\t' ' ' | tr -s ' ')
        tail2=$(tail -2 "$st" 2>/dev/null | tr '\n\t' '  ' | cut -c1-200)
    fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$bytes" "${flags:-none}" "${tail2:-}" >> "$DIAG_PATH"
    # v4: full stderr (<=3000 bytes, redacted) so we can read the scraper stats table
    ERR_PATH="${DIAG_PATH%.tsv}.err"
    {
        printf '=== %s %s exit=%s bytes=%s\n' "$1" "$2" "$3" "$bytes"
        if [[ -f "$st" ]]; then head -c 3000 "$st" | sed -E 's/((token|key|secret|password|authorization)[=: ]+)[^ ]+/\1REDACTED/Ig'; fi
        echo
    } >> "$ERR_PATH"
}

# ---- v5 canary: same http client as the scraper (runs in the scraper image). Fail-fast when blocked, fail-OPEN when unsure. ----
CANARY_PY=".tm-control/scripts/tm_canary.py"
CANARY_MODE="${CANARY_MODE:-enforce}"   # enforce | observe (log only) | off
CANARY_LOG="data/_diag/${ACCOUNT_ID}/canary_${RUN_ID}_${SEASON}.jsonl"
comp_json_for() {
    python3 - "$1" "$COMPS_JSONL" <<'PYX'
import json, sys
want, path = sys.argv[1].upper(), sys.argv[2]
for line in open(path):
    line = line.strip()
    if not line: continue
    try: o = json.loads(line)
    except Exception: continue
    h = (o.get("href") or "").strip("/").split("/")
    if h and h[-1].upper() == want:
        print(line); break
PYX
}
CANARY_STATE="skipped"
if [[ "$CANARY_MODE" != "off" && -s "$CANARY_PY" ]]; then
    EGRESS=$(curl -s -m 8 https://api.ipify.org 2>/dev/null | head -c 45 || true); EGRESS=${EGRESS:-unknown}
    echo "canary: mode=${CANARY_MODE} egress=${EGRESS}"
    CANARY_OK=0; CANARY_TRY=0; CANARY_HARD=0; CANARY_SOFT=0
    for CC in ${CANARY_COMPS:-GB1 ES1 BRA1 MLS1 IT1 L1}; do
        (( CANARY_TRY >= ${CANARY_TRIES:-3} )) && break
        CJ=$(comp_json_for "$CC"); [[ -z "$CJ" ]] && continue
        CANARY_TRY=$((CANARY_TRY+1))
        COUT=$(echo "$CJ" | timeout 200 docker run --rm -i -e CRAWLEE_MAX_USED_CPU_RATIO=1.0 -e CRAWLEE_MAX_USED_MEMORY_RATIO=1.0 -e CANARY_SEASON="$SEASON" \
                 -v "$PWD/$CANARY_PY:/c.py:ro" --entrypoint python "$DCARIBOU_IMAGE" /c.py 2> "${CANARY_LOG%.jsonl}.err" | tail -n 1 || true)
        CV=$(printf '%s' "$COUT" | python3 -c '
import json, sys
log, egress, n, comp = sys.argv[1:5]
raw = sys.stdin.read().strip()
try:
    d = json.loads(raw)
    v = str(d.get("verdict") or "NO_VERDICT")
    fl = bool((d.get("p1") or {}).get("flags") or (d.get("p2") or {}).get("flags"))
except Exception:
    d, v, fl = {"raw": raw[:300]}, "UNPARSEABLE", False
with open(log, "a") as f:
    f.write(json.dumps({"egress": egress, "try": int(n), "canary_comp": comp, "result": d}, sort_keys=True) + "\n")
print(v + (":FLAGS" if fl else ""))
' "$CANARY_LOG" "$EGRESS" "$CANARY_TRY" "$CC" || echo UNPARSEABLE)
        echo "  canary[${CC}] try ${CANARY_TRY}: ${CV}"
        case "$CV" in
            PASS|PASS:FLAGS) CANARY_OK=1; break ;;
            CHALLENGED*|EMPTY_PAGE*|REQ_FAILED*|NO_P1*|NO_FOOTER:FLAGS) CANARY_HARD=$((CANARY_HARD+1)) ;;
            *) CANARY_SOFT=$((CANARY_SOFT+1)) ;;
        esac
        sleep "${CANARY_RETRY_S:-45}"
    done
    if (( CANARY_OK == 1 )); then CANARY_STATE="ok"
    elif (( CANARY_TRY == 0 )); then CANARY_STATE="skipped"
    elif (( CANARY_SOFT == 0 && CANARY_HARD >= 1 )); then CANARY_STATE="blocked"
    else CANARY_STATE="inconclusive"; fi
    echo "canary_state=${CANARY_STATE}" >> "${GITHUB_OUTPUT:-/dev/null}"
    # canary_early_push: publish the canary evidence now (GitHub runs only; never fatal)
    if [[ -n "${GITHUB_ACTIONS:-}" && "${CANARY_EARLY_PUSH:-1}" == "1" && -f "$CANARY_LOG" ]]; then
        (
            git config user.name "tm${ACCOUNT_ID}-bot"; git config user.email "tm${ACCOUNT_ID}-bot@users.noreply.github.com"
            git add -f "$CANARY_LOG"; [[ -f "${CANARY_LOG%.jsonl}.err" ]] && git add -f "${CANARY_LOG%.jsonl}.err"
            git commit -q -m "canary: account ${ACCOUNT_ID} season ${SEASON} state=${CANARY_STATE} @ $(date -u +%H:%MZ)"
            _ok=0; for _i in 1 2 3; do git pull -q --rebase --autostash origin main && git push -q origin HEAD:main && { _ok=1; break; }; sleep 4; done
            [[ "$_ok" == 1 ]]
        ) || echo "  (early canary push failed - non-fatal)"
    fi
    echo "  canary result: ${CANARY_STATE} (ok=${CANARY_OK} hard=${CANARY_HARD} soft=${CANARY_SOFT} tries=${CANARY_TRY})"
    if [[ "$CANARY_STATE" == "blocked" && "$CANARY_MODE" == "enforce" ]]; then
        echo "CANARY_BLOCKED: the scraper sees no usable Transfermarkt pages from this runner. Stopping now (no cooldown burn). See ${CANARY_LOG}" >&2
        exit 1
    fi
fi

IDX=0
FAILS=0
CONSECUTIVE_FAILS=0
CONSECUTIVE_EMPTY=0

for COMP in $COMPS; do
    IDX=$((IDX+1))
    ELAPSED=$(( $(date -u +%s) - START_EPOCH ))
    if (( ELAPSED > MAX_SECS )); then
        echo "⏰ Budget exhausted at ${IDX}/${COUNT} (${ELAPSED}s)."
        break
    fi

    if (( CONSECUTIVE_FAILS >= CONSECUTIVE_FAIL_LIMIT || (EMPTY_STREAK_LIMIT > 0 && CONSECUTIVE_EMPTY >= EMPTY_STREAK_LIMIT) )); then
        REMAINING=$((COUNT - IDX + 1))
        echo "  (streaks: failed=${CONSECUTIVE_FAILS} empty=${CONSECUTIVE_EMPTY})"
        echo "⚠ ${CONSECUTIVE_FAILS} consecutive failures → TM throttling suspected."
        echo "  Aborting at ${IDX}/${COUNT}, skipping ${REMAINING} remaining."
        break
    fi

    OUT_DIR="data/${COMP}/${SEASON}"
    mkdir -p "$OUT_DIR"

    echo ""
    echo "━━ [$IDX/$COUNT] ${COMP} ━━━━━━━━━━━━━━━━━━━━━━━━"

    COMP_JSON=$(python3 -c "
import json, sys
with open('${COMPS_JSONL}') as f:
    for line in f:
        line = line.strip()
        if not line: continue
        try: obj = json.loads(line)
        except json.JSONDecodeError: continue
        href = obj.get('href','') or ''
        last = href.strip('/').split('/')[-1] if href else ''
        if last.upper() == '${COMP}'.upper():
            print(line); sys.exit(0)
sys.exit(1)
" 2>/dev/null)

    if [[ -z "$COMP_JSON" ]]; then
        echo "  SKIP: ${COMP} not in competitions_raw.jsonl"
        continue
    fi

    GAMES_OK=0
    if echo "$COMP_JSON" | docker run --rm -i -e CRAWLEE_MAX_USED_CPU_RATIO=1.0 -e CRAWLEE_MAX_USED_MEMORY_RATIO=1.0 "$DCARIBOU_IMAGE" \
         python -m tfmkt games -s "$SEASON" \
         > "${OUT_DIR}/games.jsonl.tmp" 2> "${OUT_DIR}/games.stderr.log"; then
        if [[ -s "${OUT_DIR}/games.jsonl.tmp" ]]; then
            mv "${OUT_DIR}/games.jsonl.tmp" "${OUT_DIR}/games.jsonl"
            rm -f "${OUT_DIR}/games.stderr.log"
            echo "  games: $(wc -l < "${OUT_DIR}/games.jsonl") rows"
            printf '%s\tREADY\t%s\t%s\n' "$COMP" "$(sha256sum "${OUT_DIR}/games.jsonl" | awk '{print $1}')" "$(wc -l < "${OUT_DIR}/games.jsonl")" >> "$MANIFEST_LEDGER"
            GAMES_OK=1
            CONSECUTIVE_FAILS=0
            CONSECUTIVE_EMPTY=0
        else
            rm -f "${OUT_DIR}/games.jsonl.tmp"
            diag_line "$COMP" EMPTY 0 "${OUT_DIR}/games.stderr.log"
            echo "  diag: $(tail -1 "$DIAG_PATH" | cut -f4-5)"
            rm -f "${OUT_DIR}/games.stderr.log"
            echo "  games: EMPTY — refusing to treat an expected partition as successful"
            printf '%s\tEMPTY\t\t0\n' "$COMP" >> "$MANIFEST_LEDGER"
            FAILS=$((FAILS+1))
            EMPTY_PARTITIONS=$((EMPTY_PARTITIONS+1))
            CONSECUTIVE_FAILS=0
            CONSECUTIVE_EMPTY=$((CONSECUTIVE_EMPTY+1))
        fi
    else
        GRC=$?
        echo "  games: FAILED (exit non-zero)"
        echo "  exit_code=${GRC}"
        diag_line "$COMP" FAILED "$GRC" "${OUT_DIR}/games.stderr.log"
        tail -3 "${OUT_DIR}/games.stderr.log" 2>/dev/null | sed 's/^/    /'
        rm -f "${OUT_DIR}/games.jsonl.tmp"
        printf '%s\tFAILED\t\t0\n' "$COMP" >> "$MANIFEST_LEDGER"
        FAILS=$((FAILS+1))
        CONSECUTIVE_FAILS=$((CONSECUTIVE_FAILS+1))
    fi

    if (( GAMES_OK == 0 )); then
        sleep "$COOLDOWN"
        continue
    fi

    # Recent games filter (last 7 days, 'Day, DD/MM/YY' format)
    python3 - <<'PY' "${OUT_DIR}/games.jsonl" "${OUT_DIR}/games_recent.jsonl"
import json, sys, datetime as dt

src, dst = sys.argv[1], sys.argv[2]
today   = dt.datetime.now(dt.timezone.utc).date()
cutoff  = today - dt.timedelta(days=7)
ceiling = today + dt.timedelta(days=1)

def parse_tm(s):
    if not s: return None
    s = s.strip()
    if "," in s:
        s = s.split(",", 1)[1].strip()
    for fmt in ("%d/%m/%y", "%d/%m/%Y"):
        try:
            return dt.datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None

recent = []
total = 0
with open(src) as f:
    for line in f:
        line = line.strip()
        if not line: continue
        total += 1
        try:
            g = json.loads(line)
        except json.JSONDecodeError:
            continue
        gd = parse_tm(g.get("date", ""))
        if gd and cutoff <= gd <= ceiling:
            recent.append(line)

with open(dst, "w") as f:
    f.write("\n".join(recent))
    if recent: f.write("\n")

print(f"  recent: {len(recent)} of {total}")
PY

    if [[ -s "${OUT_DIR}/games_recent.jsonl" ]]; then
        if cat "${OUT_DIR}/games_recent.jsonl" \
           | docker run --rm -i -e CRAWLEE_MAX_USED_CPU_RATIO=1.0 -e CRAWLEE_MAX_USED_MEMORY_RATIO=1.0 "$DCARIBOU_IMAGE" \
               python -m tfmkt game_lineups \
               > "${OUT_DIR}/game_lineups.jsonl.tmp" 2> "${OUT_DIR}/lineups.stderr.log"; then
            if [[ -s "${OUT_DIR}/game_lineups.jsonl.tmp" ]]; then
                mv "${OUT_DIR}/game_lineups.jsonl.tmp" "${OUT_DIR}/game_lineups.jsonl"
                rm -f "${OUT_DIR}/lineups.stderr.log"
                echo "  lineups: $(wc -l < "${OUT_DIR}/game_lineups.jsonl") rows"
            else
                rm -f "${OUT_DIR}/game_lineups.jsonl.tmp"
                echo "  lineups: EMPTY"
                tail -3 "${OUT_DIR}/lineups.stderr.log" 2>/dev/null | sed 's/^/    /'
            fi
        else
            echo "  lineups: failed"
            rm -f "${OUT_DIR}/game_lineups.jsonl.tmp"
        fi
    fi
    rm -f "${OUT_DIR}/games_recent.jsonl"

    sleep "$COOLDOWN"
done

FINAL_ELAPSED=$(( $(date -u +%s) - START_EPOCH ))
ELAPSED_MIN=$(( (FINAL_ELAPSED + 59) / 60 ))

echo ""
echo "=== done: ${IDX}/${COUNT} comps, ${FAILS} failed, ${FINAL_ELAPSED}s (${ELAPSED_MIN}min) ==="
echo "elapsed_min=${ELAPSED_MIN}" >> "${GITHUB_OUTPUT:-/dev/null}"

python3 .tm-control/scripts/build_partition_manifest.py \
    --ledger "$MANIFEST_LEDGER" --output "$MANIFEST_PATH" \
    --account "$ACCOUNT_ID" --season "$SEASON"
MANIFEST_RC=$?
echo "partition_manifest=${MANIFEST_PATH}" >> "${GITHUB_OUTPUT:-/dev/null}"

if (( FAILS > 0 || EMPTY_PARTITIONS > 0 || MANIFEST_RC != 0 )); then
    echo "FAILED: ${FAILS} failed or empty expected partitions; manifest=${MANIFEST_PATH}" >&2
    exit 1
fi

exit 0
