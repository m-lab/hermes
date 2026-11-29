#!/bin/bash
# Trim the local IPInfo cache to the last KEEP_DAYS days, deleting a snapshot only
# once S3 is proven to hold the identical bytes.
#
# DRY_RUN=1 BY DEFAULT: it lists what it would delete and deletes nothing. Read
# this before setting DRY_RUN=0:
#
#   closest_snapshot() picks the dump NEAREST the date being processed, from
#   whatever is on disk, with no distance limit. Once old dumps are gone, a rewrite
#   or backfill of an old date does not fail -- it silently geolocates with the
#   oldest dump left (recorded in geoloc_snapshot, but not flagged). Before any run
#   over dates older than KEEP_DAYS, restore those dumps first with
#   ipinfo_restore_from_glacier.sh (Bulk restore, up to 48 h).
#
# A snapshot is deleted only if ALL hold:
#   - its date is older than KEEP_DAYS, and it is not the newest snapshot;
#   - it is not a restore loan (those belong to the reaper, which has a clock);
#   - s3://$BUCKET/ipinfo/<name> exists with the same size AND a sha256 tag equal
#     to the local file's sha256 (computed now, not trusted from anywhere);
#   - no hermes-pipeline container is running.
set -euo pipefail

CACHE="${CACHE:-$HOME/hermes-docker-cache}"
KEEP_DAYS="${KEEP_DAYS:-60}"
DRY_RUN="${DRY_RUN:-1}"
LEDGER="${LEDGER:-$HOME/.hermes-ipinfo-loans.tsv}"
LOG="${LOG:-$HOME/logs/ipinfo_retention.log}"
BUCKET="${BUCKET:-hermes-ipinfo-archive-627275104670}"
REGION="${REGION:-us-east-2}"
export AWS_PROFILE="${AWS_PROFILE:-ipinfo-writer}"

mkdir -p "$(dirname "$LOG")"
log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$LOG"; }

case "$KEEP_DAYS" in ''|*[!0-9]*) log "ABORT: KEEP_DAYS='$KEEP_DAYS' is not a number"; exit 2 ;; esac
[ "$KEEP_DAYS" -ge 7 ] || { log "ABORT: KEEP_DAYS=$KEEP_DAYS is below the 7-day floor"; exit 2; }

if { docker ps --format '{{.Image}}' 2>/dev/null || sudo -n docker ps --format '{{.Image}}' 2>/dev/null; } \
    | grep -q 'hermes-pipeline'; then
  log "deferred: a hermes-pipeline container is running"
  exit 0
fi

CUTOFF=$(date -u -d "-$KEEP_DAYS days" +%F)
NEWEST=$(find "$CACHE" -maxdepth 1 -name 'ipinfo_*.snapshot' -type f -printf '%f\n' | sort | tail -1)
[ -n "$NEWEST" ] || { log "no snapshots in $CACHE"; exit 0; }
mode=$([ "$DRY_RUN" = "0" ] && echo DELETE || echo DRY_RUN)
log "$mode: keeping snapshots dated >= $CUTOFF (KEEP_DAYS=$KEEP_DAYS) and $NEWEST"

deleted=0; kept=0; freed=0
while read -r name; do
  d=${name#ipinfo_}; d=${d%.snapshot}
  [[ "$d" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { log "skip (unparseable name): $name"; continue; }
  [[ "$d" < "$CUTOFF" ]] || continue
  [ "$name" != "$NEWEST" ] || continue
  if [ -f "$LEDGER" ] && grep -q "^$name	" "$LEDGER"; then
    log "keep (restore loan, reaper owns it): $name"; kept=$((kept + 1)); continue
  fi
  f="$CACHE/$name"
  if ! r=$(aws s3api head-object --bucket "$BUCKET" --key "ipinfo/$name" --region "$REGION" \
        --query '[ContentLength,Metadata.sha256]' --output text 2>/dev/null); then
    log "keep (not in S3): $name"; kept=$((kept + 1)); continue
  fi
  read -r s3size s3sha <<<"$r"
  size=$(stat -c %s "$f")
  if [ "$s3size" != "$size" ]; then
    log "keep (size differs: local $size, S3 $s3size): $name"; kept=$((kept + 1)); continue
  fi
  sha=$(sha256sum "$f" | cut -d' ' -f1)
  if [ "$s3sha" != "$sha" ]; then
    log "keep (sha256 differs or untagged: S3 '$s3sha'): $name"; kept=$((kept + 1)); continue
  fi
  if [ "$DRY_RUN" = "0" ]; then
    rm -f -- "$f"; log "deleted (verified in S3): $name"
  else
    log "would delete (verified in S3): $name"
  fi
  deleted=$((deleted + 1)); freed=$((freed + size))
done < <(find "$CACHE" -maxdepth 1 -name 'ipinfo_*.snapshot' -type f -printf '%f\n' | sort)

log "$mode done: $deleted $([ "$DRY_RUN" = "0" ] && echo deleted || echo deletable), $((freed / 1024 / 1024 / 1024)) GiB; $kept kept for safety"
