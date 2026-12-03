# HERMES Pipeline — Docker Deployment

Run the HERMES union pipeline (IPv4+IPv6 anomaly detection) in a Docker container.

## VM deployment source of truth

On the HERMES VM, the authoritative production model is the union pipeline
packaged in the `hermes-pipeline` Docker image. Daily invocations use
`docker run --rm`, so the container is removed after the run; an empty
`docker ps` does not mean the union pipeline is undeployed. Confirm the image
ID/tag and inspect the dated `union_pipeline_docker_YYYYMMDD.log` before
drawing conclusions from the host process list.

The host also retains a separate legacy `hermes-wrapper` systemd pipeline under
`/home/ec2-user/hermes-code`. It can run and fail independently, but it is not
the source of truth for the Dockerized union model or the `hermes_union`
tables. Deployment audits and feature-parity reviews must inspect the files
inside `hermes-pipeline:latest` (under `/app/src/hermes/`) rather than treating
the legacy wrapper as the deployed version of this repository.

## Prerequisites

- Docker Engine 20.10+
- A Google Cloud project you can run BigQuery jobs in, set as `HERMES_PROJECT`
  (default `mlab-collaboration`, M-Lab's deployment), and an account with read access
  to M-Lab's `measurement-lab` data. See **Data access** in [README.md](README.md).
- IPInfo API token

## Quick Start

### 1. Build the image

```bash
docker build -t hermes-pipeline:latest .
```

For a release, build and validate a uniquely tagged candidate in the sandbox.
Promote that exact image with the repository helper instead of rebuilding or
retagging production by hand:

```bash
python scripts/promote_docker_image.py hermes-pipeline:candidate-YYYYMMDD
```

The helper updates `hermes-pipeline:sandbox` first, then
`hermes-pipeline:latest`, and verifies that both tags resolve to the candidate's
immutable image ID. This is the promotion invariant: production must never
contain code that is absent from sandbox. Dated candidate tags remain available
for audit and rollback.

The upload-anomaly cutover followed this path on 2026-08-31. Sandbox, production,
and the dated candidate tag all resolve to immutable image
`sha256:476add544008c9d03a8a2267a97d7e9736f924b769615dca31183c4594277927`.
See `docs/reference/upload-vs-download-signals.md` for the schema migration,
multi-date comparison, and dashboard-consumer verification.

Before promotion, the detector can be rerun and content-hashed against itself in
the staging dataset:

```bash
python scripts/verify_sandbox_repeatability.py --day YYYY-MM-DD
python scripts/compare_sandbox_prod.py --day YYYY-MM-DD
```

The repeatability helper refuses any dataset other than `hermes_staging`.

### 2. One-time VM setup

```bash
# Create persistent cache directory
sudo mkdir -p /data/hermes-cache

# Create config directory
sudo mkdir -p /etc/hermes

# Add your service account key
cp /path/to/service-account-key.json /etc/hermes/

# Create environment file with API tokens
cat > /etc/hermes/hermes.env <<EOF
HERMES_PROJECT=your-gcp-project
IPINFO_TOKEN=your-token-here
EOF

chmod 600 /etc/hermes/hermes.env
```

### 3. Run the pipeline

**Default mode** (processes last 2 days with metro grouping and IPInfo client
geography — use this for daily cron):

```bash
docker run --rm \
  --env-file /etc/hermes/hermes.env \
  -e GOOGLE_APPLICATION_CREDENTIALS=/app/credentials.json \
  -v /etc/hermes/service-account-key.json:/app/credentials.json:ro \
  -v /data/hermes-cache:/app/cache \
  hermes-pipeline
```

**On GCE with attached service account** (no key file needed):

```bash
docker run --rm \
  --env-file /etc/hermes/hermes.env \
  -v /data/hermes-cache:/app/cache \
  hermes-pipeline
```

**Explicit date range:**

```bash
docker run --rm \
  --env-file /etc/hermes/hermes.env \
  -e GOOGLE_APPLICATION_CREDENTIALS=/app/credentials.json \
  -v /etc/hermes/service-account-key.json:/app/credentials.json:ro \
  -v /data/hermes-cache:/app/cache \
  hermes-pipeline --start-date 2026-06-01 --end-date 2026-06-03
```

**Dry run** (show what would execute without running queries):

```bash
docker run --rm \
  --env-file /etc/hermes/hermes.env \
  -v /data/hermes-cache:/app/cache \
  hermes-pipeline --dry-run
```

### 4. Set up daily cron

```bash
# /etc/cron.d/hermes-pipeline
0 6 * * * root docker run --rm \
  --env-file /etc/hermes/hermes.env \
  -e GOOGLE_APPLICATION_CREDENTIALS=/app/credentials.json \
  -v /etc/hermes/service-account-key.json:/app/credentials.json:ro \
  -v /data/hermes-cache:/app/cache \
  hermes-pipeline >> /var/log/hermes-pipeline.log 2>&1
```

## CLI Options

All options from `hermes_pipeline_union.py` are passed through:

| Flag | Description |
|------|-------------|
| `--start-date YYYY-MM-DD` | Start of date range (default: 2 days ago) |
| `--end-date YYYY-MM-DD` | End of date range (default: yesterday) |
| `--interval N` | Days between processed dates (default: 1) |
| `--max-workers N` | Parallel workers (default: CPU count) |
| `--force-rerun` | Re-process dates even if output exists |
| `--rerun-dates DATE [DATE ...]` | Specific dates to re-process |
| `--delete-first` | Delete existing output before processing |
| `--skip-data-check` | Skip input data availability check |
| `--dry-run` | Show plan without executing |
| `--detection-granularity city\|metro` | Client grouping shape (default: `metro`; both modes use IPInfo) |

## Environment Variables

| Variable | Required | Description |
|----------|----------|-------------|
| `HERMES_PROJECT` | No | Google Cloud project that runs the BigQuery jobs and holds the HERMES datasets. Default `mlab-collaboration`. |
| `IPINFO_TOKEN` | Yes | IPInfo API authentication token |
| `GOOGLE_APPLICATION_CREDENTIALS` | No | Path to service account JSON inside container. Not needed on GCE with attached SA. |

## Volume Mount

| Container path | Purpose |
|---|---|
| `/app/cache` | **Required.** Persistent cache for IPInfo MMDB snapshots, RIPE IPMap CSVs, RouteViews BGP data, and rDNS results. (HOIHO lookups are cached in BigQuery, `hermes.hoiho_lookups`.) Grows to several GB over time. |

## Troubleshooting

**"ERROR: /app/cache directory does not exist"**
You forgot the volume mount. Add `-v /data/hermes-cache:/app/cache`.

**"ERROR: IPINFO_TOKEN environment variable is not set"**
Pass it via `--env-file` or `-e IPINFO_TOKEN=xxx`.

**BigQuery authentication errors**
Either mount a service account key or ensure the VM has an attached service account with BigQuery access to `$HERMES_PROJECT`.

**`Cannot run BigQuery jobs in project 'mlab-collaboration'`** (older versions: `403 ... User does not have bigquery.jobs.create permission in project mlab-collaboration`)
`HERMES_PROJECT` is unset, so the pipeline is targeting M-Lab's own deployment. Set it to a project you can run jobs in (`-e HERMES_PROJECT=my-project`); see **Data access** in [README.md](README.md). The pipeline checks this at startup with a free dry-run query, before doing any work.

**"WARNING: iso_code_2 not found"**
The RIPE IPMap country codes file is missing from the cache. It should be copied automatically on first run. If not, check that the Docker image built correctly.

**Cache directory growing too large**
Old RIPE IPMap CSV files accumulate. Periodically clean files older than 30 days:
```bash
find /data/hermes-cache/ripe_ipmap -name "geolocations_*.csv*" -mtime +30 -delete
```
