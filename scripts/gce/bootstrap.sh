#!/bin/bash
#
# bootstrap.sh turns a fresh GCE VM (Ubuntu 24.04, as created by the hermes module
# in m-lab/terraform-support) into a HERMES pipeline host. Run it as root, either
# as the instance's startup-script or by hand. It is idempotent: re-running it
# converges, it never reformats a disk that already holds a filesystem, and it
# never enables the timers unless asked.
#
# What it does, in order:
#   1. mounts the persistent data disk (formatting it only if it is blank)
#   2. installs docker, git and a python venv for the host-side helpers
#   3. creates the service user and points its cache/logs/state at the data disk
#   4. clones m-lab/hermes at HERMES_REF and builds hermes-pipeline:<sha> + :latest
#   5. writes /etc/hermes/hermes.env from Secret Manager
#   6. installs the systemd units from scripts/systemd/, rewritten for this host
#   7. enables the timers -- ONLY with ENABLE_TIMERS=1
#
# Why the timers stay off by default: until cut-over, hermes-ec2 is still running
# the same nightly against the same prod tables. Two hosts writing one date race
# past the resume guard and can double-INSERT, so turning this host on is a
# deliberate act, done after hermes-ec2's timers are stopped.
#
# Credentials: no key file. The VM's service account reaches the containers via
# the metadata server; docker-entrypoint.sh already falls back to it, and
# backfill_*.sh only mount an ADC file when one exists.

set -euo pipefail

HERMES_USER="${HERMES_USER:-hermes}"
HERMES_HOME="${HERMES_HOME:-/home/$HERMES_USER}"
HERMES_REF="${HERMES_REF:-main}"
REPO_URL="${REPO_URL:-https://github.com/m-lab/hermes.git}"
DATA_DEV="${DATA_DEV:-/dev/disk/by-id/google-hermes-data}"
DATA_MNT="${DATA_MNT:-/mnt/hermes-data}"
ENABLE_TIMERS="${ENABLE_TIMERS:-0}"
# Secret Manager secret -> hermes.env key. Only what the pipeline reads; the
# hermes-ec2 env file also carries OpenAI/Reddit/Cloudflare keys for other
# projects, which do not belong on this host.
SECRETS="${SECRETS:-hermes-ipinfo-token:IPINFO_TOKEN hermes-hoiho-token:HOIHO_TOKEN}"
# Static AWS key for the IPInfo Deep Archive bucket (NSF CloudBank account
# 627275104670), written to ~/.aws/credentials as [ipinfo-writer]. A static key,
# not a login session: long uploads fail on the latter.
AWS_SECRETS="${AWS_SECRETS:-hermes-ipinfo-writer-key-id hermes-ipinfo-writer-secret}"
# Units carried over from hermes-ec2. hermes-backfill is retired (disabled there).
# ipinfo-loan-reaper is left out: restore requests need s3:RestoreObject, which the
# writer key does not carry.
UNITS="${UNITS:-union-pipeline hermes-rewrite refresh-topology as-metadata ipinfo-archive ipinfo-retention}"

REPO="$HERMES_HOME/hermes-build-gate"
VENV="$HERMES_HOME/venv"

log() { printf '%s bootstrap: %s\n' "$(date -u +%FT%TZ)" "$*"; }
die() { log "ERROR: $*"; exit 1; }

[ "$(id -u)" -eq 0 ] || die "must run as root"

# --- 1. data disk ----------------------------------------------------------------
[ -e "$DATA_DEV" ] || die "data disk $DATA_DEV not attached"
if ! blkid "$DATA_DEV" >/dev/null 2>&1; then
  log "formatting blank data disk $DATA_DEV"
  mkfs.ext4 -m 0 -F -E lazy_itable_init=0,lazy_journal_init=0,discard "$DATA_DEV"
fi
mkdir -p "$DATA_MNT"
UUID=$(blkid -s UUID -o value "$DATA_DEV")
if ! grep -q "UUID=$UUID" /etc/fstab; then
  echo "UUID=$UUID $DATA_MNT ext4 discard,defaults,nofail 0 2" >>/etc/fstab
fi
mountpoint -q "$DATA_MNT" || mount "$DATA_MNT"

# --- 2. packages -----------------------------------------------------------------
if ! command -v docker >/dev/null || ! command -v git >/dev/null; then
  log "installing docker, git, python3-venv"
  apt-get update -q
  DEBIAN_FRONTEND=noninteractive apt-get install -y -q docker.io git python3-venv curl
fi
systemctl enable --now docker

# --- 3. user and state layout ----------------------------------------------------
id "$HERMES_USER" >/dev/null 2>&1 || useradd -m -s /bin/bash "$HERMES_USER"
usermod -aG docker "$HERMES_USER"
mkdir -p "$DATA_MNT/cache" "$DATA_MNT/logs" "$DATA_MNT/state/hermes-rewrite"
chown -R "$HERMES_USER:$HERMES_USER" "$DATA_MNT"
# The units and backfill_*.sh default to these $HOME paths; pointing them at the
# data disk keeps the scripts unchanged and keeps state off the boot disk, which
# Terraform may replace.
for pair in "hermes-docker-cache:cache" "logs:logs" ".hermes-rewrite:state/hermes-rewrite"; do
  link="$HERMES_HOME/${pair%%:*}"; target="$DATA_MNT/${pair#*:}"
  if [ -e "$link" ] && [ ! -L "$link" ]; then
    die "$link exists and is not a symlink; move its contents to $target first"
  fi
  ln -sfn "$target" "$link"
  chown -h "$HERMES_USER:$HERMES_USER" "$link"
done

as_user() { sudo -u "$HERMES_USER" -H "$@"; }

# --- 4. code and image -----------------------------------------------------------
if [ ! -d "$REPO/.git" ]; then
  as_user git clone -q "$REPO_URL" "$REPO"
fi
as_user git -C "$REPO" fetch -q origin
SHA=$(as_user git -C "$REPO" rev-parse "origin/$HERMES_REF" 2>/dev/null \
      || as_user git -C "$REPO" rev-parse "$HERMES_REF")
as_user git -C "$REPO" checkout -q "$SHA"
SHORT=$(as_user git -C "$REPO" rev-parse --short HEAD)
log "building hermes-pipeline:$SHORT from $HERMES_REF"
as_user docker build -q -t "hermes-pipeline:$SHORT" -t hermes-pipeline:latest "$REPO" >/dev/null

if [ ! -x "$VENV/bin/python" ]; then
  as_user python3 -m venv "$VENV"
fi
# google-cloud-bigquery for quota_used.py and backfill_*.sh; awscli for the
# IPInfo archive scripts (Ubuntu 24.04 ships no awscli package).
as_user "$VENV/bin/pip" install -q --upgrade google-cloud-bigquery awscli

# --- 5. secrets ------------------------------------------------------------------
MD=http://metadata.google.internal/computeMetadata/v1
PROJECT=$(curl -sf -H 'Metadata-Flavor: Google' "$MD/project/project-id") \
  || die "not on GCE (no metadata server)"
TOKEN=$(curl -sf -H 'Metadata-Flavor: Google' \
  "$MD/instance/service-accounts/default/token" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
secret() {
  curl -sf -H "Authorization: Bearer $TOKEN" \
    "https://secretmanager.googleapis.com/v1/projects/$PROJECT/secrets/$1/versions/latest:access" \
    | python3 -c 'import base64,json,sys; print(base64.b64decode(json.load(sys.stdin)["payload"]["data"]).decode().strip())' \
    || die "cannot read secret $1 in $PROJECT (missing, or the SA lacks secretAccessor)"
}
ENV_NEW=$(mktemp)
trap 'rm -f "$ENV_NEW"' EXIT
for pair in $SECRETS; do
  val=$(secret "${pair%%:*}")
  printf '%s=%s\n' "${pair#*:}" "$val" >>"$ENV_NEW"
done
install -d -m 755 /etc/hermes
install -m 600 -o "$HERMES_USER" -g "$HERMES_USER" "$ENV_NEW" /etc/hermes/hermes.env

read -r id_name secret_name <<<"$AWS_SECRETS"
key_id=$(secret "$id_name"); key_secret=$(secret "$secret_name")
printf '[ipinfo-writer]\naws_access_key_id = %s\naws_secret_access_key = %s\n' "$key_id" "$key_secret" >"$ENV_NEW"
install -d -m 700 -o "$HERMES_USER" -g "$HERMES_USER" "$HERMES_HOME/.aws"
install -m 600 -o "$HERMES_USER" -g "$HERMES_USER" "$ENV_NEW" "$HERMES_HOME/.aws/credentials"
unset key_id key_secret

# --- 6. systemd units ------------------------------------------------------------
# The repo's units are written for hermes-ec2. Rewrite the host-specific parts:
# home directory, user, and the ADC key-file mount (absent here by design).
for u in $UNITS; do
  for ext in service timer; do
    src="$REPO/scripts/systemd/$u.$ext"
    [ -f "$src" ] || die "missing $src"
    sed -e "s#/home/ec2-user#$HERMES_HOME#g" \
        -e "s#^User=ec2-user#User=$HERMES_USER#" \
        -e "s#^Group=ec2-user#Group=$HERMES_USER#" \
        -e 's# -e GOOGLE_APPLICATION_CREDENTIALS=/app/credentials.json##g' \
        -e "s# -v $HERMES_HOME/.config/gcloud/application_default_credentials.json:/app/credentials.json:ro##g" \
        "$src" >"/etc/systemd/system/$u.$ext"
  done
done
# Host-side helpers for the rewrite: this venv, and quota_used.py from the repo
# rather than a loose copy in $HOME.
install -d /etc/systemd/system/hermes-rewrite.service.d
cat >/etc/systemd/system/hermes-rewrite.service.d/gce.conf <<EOF
[Service]
Environment=VENV_PY=$VENV/bin/python
Environment=QUOTA_PY=$REPO/scripts/quota_used.py
EOF
# The archive scripts call `aws`, which lives in the venv here.
for u in ipinfo-archive ipinfo-retention; do
  install -d "/etc/systemd/system/$u.service.d"
  printf '[Service]\nEnvironment=PATH=%s/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin\n' "$VENV" \
    >"/etc/systemd/system/$u.service.d/gce.conf"
done
if grep -q application_default_credentials /etc/systemd/system/*.service; then
  die "a unit still mounts an ADC key file; the sed above no longer matches the repo units"
fi
systemctl daemon-reload

# --- 7. timers -------------------------------------------------------------------
if [ "$ENABLE_TIMERS" = "1" ]; then
  for u in $UNITS; do systemctl enable --now "$u.timer"; done
  log "timers enabled: $UNITS"
else
  log "units installed, timers NOT enabled (set ENABLE_TIMERS=1 at cut-over)"
fi
log "done: hermes-pipeline:$SHORT, data on $DATA_MNT"
