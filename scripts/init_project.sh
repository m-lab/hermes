#!/usr/bin/env bash
# Create the BigQuery datasets and empty tables HERMES needs in a fresh Google
# Cloud project. M-Lab's own deployment (mlab-collaboration) already has all of
# them, so this script refuses to target it.
#
# Usage:
#   scripts/init_project.sh <project> [--dry-run] [--metro-polygons <file>]
#   HERMES_PROJECT=<project> scripts/init_project.sh [--dry-run]
#
# Idempotent: existing datasets and tables are left untouched, so it is safe to
# re-run after a partial failure. Creating empty tables bills nothing; loading
# the two seeds (hermes.site_to_state, hermes.metro_polygons_v2) is a free load job.
#
# hermes.metro_polygons_v2 (~20 MB) is too large for the repository, so it is
# downloaded from a GitHub release and checked against a pinned SHA-256. Pass
# --metro-polygons <file> to load a copy you already have instead.
#
# Table definitions live in scripts/schemas/: tables.tsv (partitioning,
# clustering, how each table is populated) plus one <dataset>.<table>.json
# schema per table, exported from the live mlab-collaboration tables.
# See docs/initial_configuration.md for what to run afterwards.
set -euo pipefail

# The datasets must share a location with M-Lab's measurement-lab datasets (US
# multi-region): BigQuery cannot join tables across locations.
LOCATION=US
DATASETS=(hermes ix_data hermes_union)

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
schemas="$here/schemas"

# M-Lab's production metro polygons (build 2026-08-v2), exported with the
# geometry as hex WKB, the one text encoding that round-trips every polygon
# exactly (WKT and GeoJSON each lose precision on one).
METRO_POLYGONS_URL="https://github.com/m-lab/hermes/releases/download/metro-polygons-2026-08-v2/hermes.metro_polygons_v2.ndjson.gz"
METRO_POLYGONS_SHA256="0223494af6b619241ba9f1f55a6ee4d95d7a31fc77ea0231df5e53fd5279a125"

project="${HERMES_PROJECT:-}"
dry_run=0
metro_seed=""
while (($#)); do
  arg="$1"
  shift
  case "$arg" in
    --dry-run) dry_run=1 ;;
    --metro-polygons)
      metro_seed="${1:?--metro-polygons needs a file}"
      shift
      ;;
    -h | --help)
      sed -n '2,21p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    -*)
      echo "unknown option: $arg" >&2
      exit 2
      ;;
    *) project="$arg" ;;
  esac
done

if [[ -z "$project" ]]; then
  echo "usage: $0 <project> [--dry-run]   (or set HERMES_PROJECT)" >&2
  exit 2
fi
if [[ "$project" == "mlab-collaboration" ]]; then
  echo "refusing: mlab-collaboration is M-Lab's deployment and is already configured" >&2
  exit 2
fi
if ! command -v bq >/dev/null; then
  echo "bq not found: install the Google Cloud SDK and run 'gcloud auth login'" >&2
  exit 1
fi

run() {
  if ((dry_run)); then
    printf '[dry-run]'
    printf ' %q' "$@"
    printf '\n'
  else
    "$@"
  fi
}

exists() { bq --project_id="$project" show "$1" >/dev/null 2>&1; }

# Row count of a table, or empty if it cannot be read.
row_count() {
  bq --project_id="$project" query --nouse_legacy_sql --format=csv --quiet \
    "SELECT COUNT(*) FROM \`$1\`" 2>/dev/null | tail -n 1 || true
}

sha256() {
  if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi |
    cut -d' ' -f1
}

for ds in "${DATASETS[@]}"; do
  if exists "$project:$ds"; then
    echo "exists   dataset $project:$ds"
  else
    echo "create   dataset $project:$ds"
    run bq --project_id="$project" --location="$LOCATION" mk --dataset "$project:$ds"
  fi
done

# Columns: dataset, table, partition_field, clustering, require_partition_filter,
# populated_by. "-" marks an empty value so tab-splitting never collapses fields.
while IFS=$'\t' read -r ds table part_field clustering require_filter _populated_by; do
  [[ -z "$ds" || "$ds" == \#* ]] && continue
  ref="$project:$ds.$table"
  schema="$schemas/$ds.$table.json"
  if [[ ! -f "$schema" ]]; then
    echo "missing schema file: $schema" >&2
    exit 1
  fi
  if exists "$ref"; then
    echo "exists   table   $ref"
    continue
  fi
  args=(mk --table)
  if [[ "$part_field" != "-" ]]; then
    args+=(--time_partitioning_field="$part_field" --time_partitioning_type=DAY)
  fi
  if [[ "$clustering" != "-" ]]; then
    args+=(--clustering_fields="$clustering")
  fi
  if [[ "$require_filter" == "true" ]]; then
    args+=(--require_partition_filter)
  fi
  echo "create   table   $ref"
  run bq --project_id="$project" "${args[@]}" "$ref" "$schema"
done <"$schemas/tables.tsv"

# hermes.site_to_state is static (M-Lab site -> city/state); ship its contents.
seed="$schemas/data/hermes.site_to_state.csv"
site_ref="$project:hermes.site_to_state"
rows="$(row_count "$project.hermes.site_to_state")"
if [[ "$rows" =~ ^[1-9][0-9]*$ ]]; then
  echo "exists   rows    $site_ref ($rows rows)"
else
  echo "load     rows    $site_ref <- ${seed#"$here"/}"
  run bq --project_id="$project" load --source_format=CSV --skip_leading_rows=1 \
    "$site_ref" "$seed"
fi

# hermes.metro_polygons_v2: step 04 joins it, so an empty table drops every row.
metro_ref="$project:hermes.metro_polygons_v2"
rows="$(row_count "$project.hermes.metro_polygons_v2")"
if [[ "$rows" =~ ^[1-9][0-9]*$ ]]; then
  echo "exists   rows    $metro_ref ($rows rows)"
elif ((dry_run)) && [[ -z "$metro_seed" ]]; then
  echo "load     rows    $metro_ref <- $METRO_POLYGONS_URL"
else
  if [[ -z "$metro_seed" ]]; then
    tmpdir="$(mktemp -d)"
    trap 'rm -rf "$tmpdir"' EXIT
    metro_seed="$tmpdir/hermes.metro_polygons_v2.ndjson.gz"
    echo "download         $METRO_POLYGONS_URL"
    curl -fsSL -o "$metro_seed" "$METRO_POLYGONS_URL"
  fi
  got="$(sha256 "$metro_seed")"
  if [[ "$got" != "$METRO_POLYGONS_SHA256" ]]; then
    echo "checksum mismatch for $metro_seed: got $got, want $METRO_POLYGONS_SHA256" >&2
    exit 1
  fi
  echo "load     rows    $metro_ref <- $(basename "$metro_seed")"
  run bq --project_id="$project" load --source_format=NEWLINE_DELIMITED_JSON \
    "$metro_ref" "$metro_seed"
fi

cat <<EOF

Done. Tables are created empty, apart from the two seeds above. Next (docs/initial_configuration.md):
  export HERMES_PROJECT=$project
  PYTHONPATH=src python -m hermes.pipeline.bootstrap_tables
  PYTHONPATH=src python -m hermes.pipeline.refresh_topology_tables --date <YYYY-MM-DD> --ip-version both
EOF
