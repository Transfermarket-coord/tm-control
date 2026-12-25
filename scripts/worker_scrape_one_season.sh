#!/usr/bin/env bash
# worker_scrape_daily.sh v4
# v4 changes (over v3):
#   - MAX_SECS now has 10-min buffer before GHA 360min hard kill
#   - break 2 equivalent not needed here (single loop)
#   - Everything else carried from v3 (set -e removed, date parser fixed,
#     elapsed_min computed in bash, rate-limit cascade abort)

# v6 changes (25 Dec 2026, audit): (1) output sorted by game_id: same content = same sha256, so the loader skips it  (2) one retry after a failed read, never after a
#   block signal  (3) line-ups: one bad page no longer throws away all other games  (4) after 3 empty pages in a row, or a block signal, the canary runs again; blocked =
#   stop (marker CANARY_BLOCKED, the lane rests)  (5) optional plan files written by the runner: plan/skip_<label>.txt, plan/lineups_todo.txt  (6) EMPTY is not counted as failed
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

# v6: skip plan (finished seasons are read every 14 days). Made by the planner on gs, checked by the runner. No file = read everything.
SKIP_FILE=".tm-control/plan/skip_${SEASON}.txt"
if [[ "${USE_SKIP_PLAN:-0}" == "1" && -s "$SKIP_FILE" ]]; then
    ALL_N=$(echo "$COMPS" | wc -w)
    COMPS=$(echo "$COMPS" | awk -v f="$SKIP_FILE" 'BEGIN{while((getline l < f) > 0){split(l, a, " "); if(a[1] != "") s[toupper(a[1])]=1}}{for(i=1;i<=NF;i++) if(!(toupper($i) in s)) printf "%s ", $i}')
    echo "skip plan: ${ALL_N} assigned, $(echo "$COMPS" | wc -w) due today"
    if [[ -z "${COMPS// /}" ]]; then
        python3 - "$MANIFEST_PATH" "$ACCOUNT_ID" "$SEASON" <<'PYE'
import datetime as dt, hashlib, json, os, sys
out, acct, season = sys.argv[1], sys.argv[2], int(sys.argv[3])
p = {"schema_version": 1, "account_id": acct, "season": season, "observed_at": dt.datetime.now(dt.timezone.utc).isoformat(), "partitions": []}
p["manifest_sha256"] = hashlib.sha256(json.dumps(p, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
os.makedirs(os.path.dirname(out), exist_ok=True)
open(out, "w", encoding="utf-8").write(json.dumps(p, sort_keys=True, indent=2) + "\n")
PYE
        echo "=== done: 0/0 comps, 0 failed, 0 empty, line-ups 0/0, 0s (0min) ==="
        exit 0
    fi
fi

COUNT=$(echo "$COMPS" | wc -w)
echo "Assigned: ${COUNT} competitions"

# v6: same content = same bytes. The crawler prints games in random order; sorted by game_id an unchanged season keeps its sha256. "strict" drops cut lines.
canon() {
    python3 - "$1" "${2:-}" <<'PYC'
import json, os, sys
p, strict = sys.argv[1], sys.argv[2] == "strict"
def gid(l):
    try: g = json.loads(l).get("game_id")
    except (ValueError, AttributeError): return None
    return g if isinstance(g, int) and not isinstance(g, bool) else None
with open(p, encoding="utf-8", errors="surrogateescape", newline="\n") as f: rows = [(gid(l), l.rstrip("\r\n")) for l in f if l.strip()]
if strict: rows = [r for r in rows if r[0] is not None]
rows = sorted(set(rows), key=lambda r: (r[0] is None, r[0] or 0, r[1]))
with open(p + ".s", "w", encoding="utf-8", errors="surrogateescape", newline="\n") as f: f.writelines(l + "\n" for _, l in rows)
os.replace(p + ".s", p)
PYC
}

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

# v6: is the site refusing us in the middle of a run? Same canary as at the start, two tries. Returns 0 when blocked.
blocked_now() {
    local i v="none"
    [[ "$CANARY_MODE" == "off" || ! -s "$CANARY_PY" ]] && return 1
    for i in 1 2; do
        v=$(comp_json_for GB1 | timeout 200 docker run --rm -i -e CRAWLEE_MAX_USED_CPU_RATIO=1.0 -e CRAWLEE_MAX_USED_MEMORY_RATIO=1.0 -e CANARY_SEASON="$SEASON" \
              -v "$PWD/$CANARY_PY:/c.py:ro" --entrypoint python "$DCARIBOU_IMAGE" /c.py 2>/dev/null | tail -n 1 \
            | python3 -c 'import json, sys
try: print(json.loads(sys.stdin.read()).get("verdict"))
except Exception: print("UNPARSEABLE")')
        echo "  mid-run canary try ${i}: ${v}"
        [[ "$v" == "PASS" ]] && return 1
        (( i == 1 )) && sleep "${CANARY_RETRY_S:-45}"
    done
    case "$v" in CHALLENGED|EMPTY_PAGE|REQ_FAILED|NO_P1) return 0 ;; *) return 1 ;; esac
}
BLOCKED_MID=0; LU_WANT=0; LU_GOT=0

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

    GAMES_OK=0; GRC=1; SIGNAL=0
    for TRY in 1 2; do   # v6: a single HTTP 502 used to cost the whole competition for a day
        T_TRY=$(date -u +%s)
        echo "$COMP_JSON" | docker run --rm -i -e CRAWLEE_MAX_USED_CPU_RATIO=1.0 -e CRAWLEE_MAX_USED_MEMORY_RATIO=1.0 "$DCARIBOU_IMAGE" \
             python -m tfmkt games -s "$SEASON" \
             > "${OUT_DIR}/games.jsonl.tmp" 2> "${OUT_DIR}/games.stderr.log"
        GRC=$?
        (( GRC == 0 )) && break
        if grep -aqE 'status code: (202|403|405|429)' "${OUT_DIR}/games.stderr.log"; then SIGNAL=1; echo "  games: block signal (exit ${GRC}), no retry"; break; fi
        if (( TRY == 2 || $(date -u +%s) - T_TRY > 600 )); then break; fi
        echo "  games: attempt 1 failed (exit ${GRC}), one retry in ${RETRY_S:-60}s"; sleep "${RETRY_S:-60}"
    done
    if (( GRC == 0 )); then
        if [[ -s "${OUT_DIR}/games.jsonl.tmp" ]]; then
            canon "${OUT_DIR}/games.jsonl.tmp"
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
            EMPTY_PARTITIONS=$((EMPTY_PARTITIONS+1))
            CONSECUTIVE_FAILS=0
            CONSECUTIVE_EMPTY=$((CONSECUTIVE_EMPTY+1))
            if (( CONSECUTIVE_EMPTY % 3 == 0 )) && blocked_now; then BLOCKED_MID=1; fi
        fi
    else
        echo "  games: FAILED (exit non-zero)"
        echo "  exit_code=${GRC}"
        diag_line "$COMP" FAILED "$GRC" "${OUT_DIR}/games.stderr.log"
        tail -3 "${OUT_DIR}/games.stderr.log" 2>/dev/null | sed 's/^/    /'
        rm -f "${OUT_DIR}/games.jsonl.tmp"
        printf '%s\tFAILED\t\t0\n' "$COMP" >> "$MANIFEST_LEDGER"
        FAILS=$((FAILS+1))
        CONSECUTIVE_FAILS=$((CONSECUTIVE_FAILS+1))
        if (( SIGNAL == 1 )) && blocked_now; then BLOCKED_MID=1; fi
    fi

    if (( BLOCKED_MID == 1 )); then
        echo "CANARY_BLOCKED: the site refuses this address in the middle of the run (after ${IDX}/${COUNT}). Stopping now, the lane rests." >&2
        break
    fi

    if (( GAMES_OK == 0 )); then
        sleep "$COOLDOWN"
        continue
    fi

    # Recent games filter (last 7 days, 'Day, DD/MM/YY' format)
    python3 - <<'PY' "${OUT_DIR}/games.jsonl" "${OUT_DIR}/games_recent.jsonl" ".tm-control/plan/lineups_todo.txt"
import json, sys, datetime as dt

src, dst = sys.argv[1], sys.argv[2]
try:    # v6: games that have no line-up in the database yet, whatever their date (list from the planner)
    todo = {int(x) for x in open(sys.argv[3]).read().split()}
except (OSError, ValueError):
    todo = set()
n_todo  = 0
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
        elif g.get("game_id") in todo:
            recent.append(line); n_todo += 1

with open(dst, "w") as f:
    f.write("\n".join(recent))
    if recent: f.write("\n")

print(f"  recent: {len(recent) - n_todo} of {total}" + (f" + {n_todo} older without line-up" if n_todo else ""))
PY

    if [[ -s "${OUT_DIR}/games_recent.jsonl" ]]; then
        WANT=$(grep -c . "${OUT_DIR}/games_recent.jsonl")
        docker run --rm -i -e CRAWLEE_MAX_USED_CPU_RATIO=1.0 -e CRAWLEE_MAX_USED_MEMORY_RATIO=1.0 "$DCARIBOU_IMAGE" python -m tfmkt game_lineups \
            < "${OUT_DIR}/games_recent.jsonl" > "${OUT_DIR}/game_lineups.jsonl.tmp" 2> "${OUT_DIR}/lineups.stderr.log"
        LRC=$?
        canon "${OUT_DIR}/game_lineups.jsonl.tmp" strict
        GOT=$(grep -c . "${OUT_DIR}/game_lineups.jsonl.tmp"); LU_WANT=$((LU_WANT+WANT)); LU_GOT=$((LU_GOT+GOT))
        if (( GOT > 0 )); then
            mv "${OUT_DIR}/game_lineups.jsonl.tmp" "${OUT_DIR}/game_lineups.jsonl"
            if (( GOT >= WANT )); then echo "  lineups: ${GOT} rows"
            else echo "  lineups: PARTIAL ${GOT} of ${WANT} (exit ${LRC})"; diag_line "$COMP" LINEUPS_PARTIAL "$LRC" "${OUT_DIR}/lineups.stderr.log"; fi
        else
            rm -f "${OUT_DIR}/game_lineups.jsonl.tmp"
            echo "  lineups: failed (0 of ${WANT}, exit ${LRC})"; diag_line "$COMP" LINEUPS_FAILED "$LRC" "${OUT_DIR}/lineups.stderr.log"
        fi
        if grep -aqE 'status code: (202|403|405|429)' "${OUT_DIR}/lineups.stderr.log" && blocked_now; then
            echo "CANARY_BLOCKED: the site refuses this address in the middle of the run (line-ups of ${COMP}). Stopping now, the lane rests." >&2
            rm -f "${OUT_DIR}/lineups.stderr.log" "${OUT_DIR}/games_recent.jsonl"; BLOCKED_MID=1; break
        fi
        rm -f "${OUT_DIR}/lineups.stderr.log"
    fi
    rm -f "${OUT_DIR}/games_recent.jsonl"

    sleep "$COOLDOWN"
done

FINAL_ELAPSED=$(( $(date -u +%s) - START_EPOCH ))
ELAPSED_MIN=$(( (FINAL_ELAPSED + 59) / 60 ))

echo ""
echo "=== done: ${IDX}/${COUNT} comps, ${FAILS} failed, ${EMPTY_PARTITIONS} empty, line-ups ${LU_GOT}/${LU_WANT}, ${FINAL_ELAPSED}s (${ELAPSED_MIN}min) ==="
echo "elapsed_min=${ELAPSED_MIN}" >> "${GITHUB_OUTPUT:-/dev/null}"

python3 .tm-control/scripts/build_partition_manifest.py \
    --ledger "$MANIFEST_LEDGER" --output "$MANIFEST_PATH" \
    --account "$ACCOUNT_ID" --season "$SEASON"
MANIFEST_RC=$?
echo "partition_manifest=${MANIFEST_PATH}" >> "${GITHUB_OUTPUT:-/dev/null}"

if (( FAILS > 0 || EMPTY_PARTITIONS > 0 || MANIFEST_RC != 0 || BLOCKED_MID == 1 )); then
    echo "NOT_CLEAN: ${FAILS} failed, ${EMPTY_PARTITIONS} empty, blocked=${BLOCKED_MID}; manifest=${MANIFEST_PATH}" >&2
    exit 1
fi

exit 0
