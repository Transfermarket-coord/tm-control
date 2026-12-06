#!/usr/bin/env bash
# worker_scrape_daily.sh v5 (wrapper) - TM-01 / TM-06 fix, CANDIDATE_PENDING_OWNER (D2=A, D3=A)
# What changed vs v4 (v4 logic is kept byte-for-byte in worker_scrape_one_season.sh):
#   1. Scrapes TWO season labels per day: $SEASON and $SEASON-1 (override with SEASONS="2026 2025").
#      Reason: calendar-year leagues keep label 2025 for league-year 2026 (ARG2 saison_id=2025 = Feb-Nov 2026).
#   2. The run is RED (exit 1) when it did not produce truthful data:
#        - no manifest for a label (inner script died early)       -> NO_MANIFEST
#        - any partition FAILED (docker exit non-zero)             -> FAILED
#        - zero READY partitions across all labels                 -> NO_DATA  (the 4 Dec 2026 failure mode)
#        - EMPTY_POLICY=ANY: any EMPTY partition also fails (strict R8 behaviour)
#   3. Writes data/_manifests/<account>/run_summary_<run_id>.json (per label ready/empty/failed counts).
# Env in: ACCOUNT_ID SEASON DCARIBOU_IMAGE COMP_COOLDOWN_S MAX_MINUTES (as v4). Optional: SEASONS, EMPTY_POLICY=ALL|ANY
set -u

: "${ACCOUNT_ID:?ACCOUNT_ID missing}"
: "${SEASON:?SEASON missing}"
if ! [[ "$SEASON" =~ ^[0-9]{4}$ ]]; then echo "FATAL: SEASON must be 4 digits (got '$SEASON')" >&2; exit 2; fi

if [[ -z "${SEASONS:-}" ]]; then   # previous label only on Sundays (UTC): keeps the monthly quota safe (fix 2026-12-06)
    if [[ "${TM_DAILY_DOW:-$(date -u +%u)}" == "7" ]]; then SEASONS="$SEASON $((SEASON - 1))"; else SEASONS="$SEASON"; fi
fi
EMPTY_POLICY="${EMPTY_POLICY:-ALL}"
case "$EMPTY_POLICY" in ALL|ANY) ;; *) echo "FATAL: EMPTY_POLICY must be ALL or ANY" >&2; exit 2 ;; esac
export RUN_ID="${GITHUB_RUN_ID:-manual-$(date -u +%Y%m%dT%H%M%SZ)}"
INNER="${INNER_SCRIPT:-.tm-control/scripts/worker_scrape_one_season.sh}"
SUMMARY_DIR="data/_manifests/${ACCOUNT_ID}"
mkdir -p "$SUMMARY_DIR"

# time budget is shared: each label gets an equal slice of MAX_MINUTES
N_SEASONS=$(echo "$SEASONS" | wc -w)
TOTAL_MIN="${MAX_MINUTES:-320}"
SLICE_MIN=$(( TOTAL_MIN / N_SEASONS ))
(( SLICE_MIN < 15 )) && SLICE_MIN=15

echo "=== daily scrape v5: account=${ACCOUNT_ID} labels=[${SEASONS}] empty_policy=${EMPTY_POLICY} slice=${SLICE_MIN}min run=${RUN_ID} ==="

TOTAL_READY=0; TOTAL_EMPTY=0; TOTAL_FAILED=0; MISSING=0
SUMMARY_ROWS=""
for S in $SEASONS; do
    echo ""
    echo "######## label ${S} ########"
    SEASON="$S" MAX_MINUTES="$SLICE_MIN" bash "$INNER"
    RC=$?
    MAN="data/_manifests/${ACCOUNT_ID}/${S}/${RUN_ID}.json"
    if [[ ! -s "$MAN" ]]; then
        echo "SEASON_SUMMARY season=${S} inner_rc=${RC} NO_MANIFEST"
        MISSING=$((MISSING + 1))
        SUMMARY_ROWS="${SUMMARY_ROWS}${S}:NO_MANIFEST "
        continue
    fi
    COUNTS=$(python3 - "$MAN" <<'PY'
import json, sys
p = json.load(open(sys.argv[1]))["partitions"]
c = {"READY": 0, "EMPTY": 0, "FAILED": 0}
for x in p:
    c[x["status"]] += 1
print(c["READY"], c["EMPTY"], c["FAILED"])
PY
)
    read -r R E F <<< "$COUNTS"
    echo "SEASON_SUMMARY season=${S} inner_rc=${RC} ready=${R} empty=${E} failed=${F}"
    TOTAL_READY=$((TOTAL_READY + R)); TOTAL_EMPTY=$((TOTAL_EMPTY + E)); TOTAL_FAILED=$((TOTAL_FAILED + F))
    SUMMARY_ROWS="${SUMMARY_ROWS}${S}:${R}/${E}/${F} "
done

python3 - "$SUMMARY_DIR/run_summary_${RUN_ID}.json" "$ACCOUNT_ID" "$SEASONS" "$EMPTY_POLICY" \
    "$TOTAL_READY" "$TOTAL_EMPTY" "$TOTAL_FAILED" "$MISSING" "$SUMMARY_ROWS" <<'PY'
import json, sys, datetime as dt
out, acct, seasons, pol, r, e, f, m, rows = sys.argv[1:10]
json.dump({"account_id": acct, "labels": seasons.split(), "empty_policy": pol,
           "ready": int(r), "empty": int(e), "failed": int(f), "labels_without_manifest": int(m),
           "per_label_ready_empty_failed": rows.split(),
           "observed_at": dt.datetime.now(dt.timezone.utc).isoformat()}, open(out, "w"), indent=2, sort_keys=True)
PY

VERDICT="OK"
if (( MISSING > 0 )); then VERDICT="NO_MANIFEST"
elif (( TOTAL_FAILED > 0 )); then VERDICT="FAILED"
elif (( TOTAL_READY == 0 )); then VERDICT="NO_DATA"
elif [[ "$EMPTY_POLICY" == "ANY" ]] && (( TOTAL_EMPTY > 0 )); then VERDICT="EMPTY_PARTITIONS"
fi
echo ""
echo "=== RUN_VERDICT=${VERDICT} ready=${TOTAL_READY} empty=${TOTAL_EMPTY} failed=${TOTAL_FAILED} missing_manifests=${MISSING} ==="
echo "run_verdict=${VERDICT}" >> "${GITHUB_OUTPUT:-/dev/null}"
[[ "$VERDICT" == "OK" ]] && exit 0
exit 1
