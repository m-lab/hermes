#!/bin/bash
# Daily: archive every local IPInfo snapshot not yet in S3 Deep Archive.
#
# The pipeline downloads one ~850 MB dump per day into the cache and nothing else
# copies it anywhere, so until this ran the VM disk was the only copy of 182 dumps
# (archived by hand 2026-11-28). This keeps the archive current so the cache can be
# trimmed by ipinfo_retention.sh without losing anything.
#
# Hands the whole cache to ipinfo_archive_to_glacier.sh, which HEADs each object
# and skips those already archived, so re-runs are cheap and a missed day is
# caught up by the next one.
#
# Two guards against archiving a half-written file -- which would be permanent,
# since an object that exists is never re-uploaded:
#   1. defer while a hermes-pipeline container runs (it may be downloading);
#   2. only consider files untouched for MIN_AGE_MIN minutes.
#
# Needs the static `ipinfo-writer` profile, never `aws login` credentials (long
# uploads fail on those; see docs/reference/ipinfo-archive-s3.md).
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ARCHIVER="${ARCHIVER:-$HERE/ipinfo_archive_to_glacier.sh}"
CACHE="${CACHE:-$HOME/hermes-docker-cache}"
MIN_AGE_MIN="${MIN_AGE_MIN:-60}"
LOG="${LOG:-$HOME/logs/ipinfo_archive.log}"
export AWS_PROFILE="${AWS_PROFILE:-ipinfo-writer}"
export BUCKET="${BUCKET:-hermes-ipinfo-archive-627275104670}"

mkdir -p "$(dirname "$LOG")"
log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$LOG"; }

pipeline_running() {
  { docker ps --format '{{.Image}}' 2>/dev/null || sudo -n docker ps --format '{{.Image}}' 2>/dev/null; } \
    | grep -q 'hermes-pipeline'
}
if pipeline_running; then
  log "deferred: a hermes-pipeline container is running"
  exit 0
fi

MANIFEST=$(mktemp)
OUT=$(mktemp)
trap 'rm -f "$MANIFEST" "$OUT"' EXIT
find "$CACHE" -maxdepth 1 -name 'ipinfo_*.snapshot' -type f -mmin +"$MIN_AGE_MIN" | sort >"$MANIFEST"
log "checking $(wc -l <"$MANIFEST") snapshots against s3://$BUCKET"

RC=0
MANIFEST="$MANIFEST" "$ARCHIVER" >"$OUT" 2>&1 || RC=$?
grep -v '^already archived: ' "$OUT" >>"$LOG" || true
UP=$(grep -c '  ok ' "$OUT" || true)
if [ "$RC" -eq 0 ]; then
  log "ok: $UP uploaded, $(grep -c '^already archived: ' "$OUT" || true) already archived"
else
  log "FAILED rc=$RC after $UP uploads"
  exit 1
fi
