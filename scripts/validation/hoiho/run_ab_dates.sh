#!/usr/bin/env bash
# HOIHO A/D staging comparison, one shared step 02/03 run per date.
#
#   seed (init_staging --copy-inputs: resets hermes_staging.geolocation to prod's copy)
#   -> 02+03 once
#   -> arm A: step 04-07 with IMG_A (the step 04 being replaced; frozen geolocation)
#   -> restore the HOIHO-refreshed geolocation from SNAPSHOT
#   -> HOIHO refresh for the date (only hostnames not yet in hoiho_lookups) -> re-snapshot
#   -> arm D: step 04-07 with IMG_D
#
# Writes only hermes_staging (copies suffixed abd_<YYYYMMDD>_{A,D,r1}). Run on
# hermes-ec2, which fits ONE 28 GB container: it refuses to start a stage less than
# MIN_HOURS_BEFORE_NIGHTLY before the 15:00 UTC nightly, while the nightly container
# is running, or above QUOTA_STOP_TIB of the per-user daily BigQuery quota. Costs
# ~1.9 TiB per date (2026-11 measurements); the longest stage is ~1.2 h.
#
# Before the first date, snapshot a HOIHO-refreshed hermes_staging.geolocation:
#   CREATE OR REPLACE TABLE hermes_staging.geolocation_hoiho_snapshot AS
#   SELECT * FROM hermes_staging.geolocation
#
# Usage (env overrides):
#   DATES="2026-11-16 2026-11-19" IMG_A=hermes-pipeline:<old> IMG_D=hermes-pipeline:<new> \
#   CLONE=~/hermes-hoiho-validate CLONE_SHA=<sha of IMG_D's commit> \
#     scripts/validation/hoiho/run_ab_dates.sh
# then: python scripts/validation/hoiho/build_evidence_tables.py
set -euo pipefail

read -r -a DATES <<< "${DATES:?set DATES, e.g. \"2026-11-16 2026-11-19\"}"
IMG_A=${IMG_A:?image for arm A}
IMG_D=${IMG_D:?image for arm D}
CLONE=${CLONE:-$HOME/hermes-hoiho-validate}
CLONE_SHA=${CLONE_SHA:?commit the clone must be at (scripts are mounted from it)}
ST=${ST:-mlab-collaboration.hermes_staging}
SNAPSHOT=${SNAPSHOT:-$ST.geolocation_hoiho_snapshot}
MIN_HOURS_BEFORE_NIGHTLY=${MIN_HOURS_BEFORE_NIGHTLY:-2}
QUOTA_STOP_TIB=${QUOTA_STOP_TIB:-11}
QUOTA_CMD=${QUOTA_CMD:-"$HOME/hermes-code-union/venv/bin/python $HOME/quota_used.py"}

guard() {
  local hours_left used
  # 10# : "08"/"09" are not octal
  hours_left=$(( (15 - 10#$(date -u +%H) + 24) % 24 ))
  if [ "$hours_left" -lt "$MIN_HOURS_BEFORE_NIGHTLY" ] \
     || docker ps --format '{{.Names}}' | grep -q '^union-nightly$'; then
    echo "=== $(date -u +%FT%TZ) DEADLINE before $1 (${hours_left}h to the nightly)"; exit 3
  fi
  used=$($QUOTA_CMD 2>/dev/null | tail -1)
  if awk -v u="$used" -v s="$QUOTA_STOP_TIB" 'BEGIN { exit !(u >= s) }'; then
    echo "=== $(date -u +%FT%TZ) QUOTA ${used} TiB >= ${QUOTA_STOP_TIB} before $1"; exit 4
  fi
  echo "=== $(date -u +%FT%TZ) START $1 (quota used ${used} TiB)"
}

run() {  # name image args...
  local name=$1 img=$2; shift 2
  guard "$name"
  if ! docker run --rm --name hermes-validate --memory=28g \
      -v "$HOME/.config/gcloud/application_default_credentials.json:/app/credentials.json:ro" \
      -e GOOGLE_APPLICATION_CREDENTIALS=/app/credentials.json \
      -v "$CLONE/scripts:/app/scripts:ro" \
      --entrypoint python "$img" "$@"; then
    echo "=== $(date -u +%FT%TZ) FAILED $name"; exit 1
  fi
  echo "=== $(date -u +%FT%TZ) DONE $name"
}

copy_table() {  # name dst src
  run "$1" "$IMG_D" -c "from google.cloud import bigquery as b; b.Client(project='mlab-collaboration').query('CREATE OR REPLACE TABLE \`$2\` AS SELECT * FROM \`$3\`').result()"
}

if [ "$(git -C "$CLONE" rev-parse HEAD)" != "$CLONE_SHA" ]; then
  echo "clone is not at $CLONE_SHA"; exit 2
fi
for D in "${DATES[@]}"; do
  T=${D//-/}
  run "seed $D"  "$IMG_D" -m hermes.pipeline.init_staging --copy-inputs --start "$D" --end "$D"
  run "det $D"   "$IMG_D" scripts/staging_validate_day.py --date "$D" --suffix "abd_$T" --stage det --det-runs 1
  run "armA $D"  "$IMG_A" scripts/staging_validate_day.py --date "$D" --suffix "abd_${T}_A" --stage rest
  copy_table "restore geolocation $D" "$ST.geolocation" "$SNAPSHOT"
  run "hoiho $D" "$IMG_D" scripts/staging_validate_day.py --date "$D" --suffix "abd_$T" --stage hoiho
  copy_table "snapshot geolocation $D" "$SNAPSHOT" "$ST.geolocation"
  run "armD $D"  "$IMG_D" scripts/staging_validate_day.py --date "$D" --suffix "abd_${T}_D" --stage rest
  echo "=== $(date -u +%FT%TZ) DATE DONE $D"
done
# A unique terminator: staging_validate_day.py prints "=== ALL DONE" after every stage.
echo "=== $(date -u +%FT%TZ) AB RUN COMPLETE"
