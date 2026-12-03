<p align="center">
  <img src="docs/hermes-logo.png" alt="HERMES" width="520">
</p>

# HERMES

<p align="center">
  <a href="https://github.com/m-lab/hermes/actions/workflows/ci.yml"><img src="https://github.com/m-lab/hermes/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/m-lab/hermes/actions/workflows/codeql.yml"><img src="https://github.com/m-lab/hermes/actions/workflows/codeql.yml/badge.svg" alt="CodeQL"></a>
  <a href="https://github.com/m-lab/hermes/actions/workflows/sql-lint.yml"><img src="https://github.com/m-lab/hermes/actions/workflows/sql-lint.yml/badge.svg" alt="SQL Lint"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" alt="License: Apache 2.0"></a>
  <img src="https://img.shields.io/badge/python-3.11%2B-blue.svg" alt="Python 3.11+">
  <a href="https://hermes-dashboard.org"><img src="https://img.shields.io/badge/dashboard-hermes--dashboard.org-brightgreen.svg" alt="Live dashboard"></a>
</p>

<p align="center">
  <b>🌐 Live dashboard: <a href="https://hermes-dashboard.org">hermes-dashboard.org</a></b>
</p>

HERMES is a public, path-aware Internet performance observatory that repurposes user-initiated M-Lab NDT speed tests to detect and localize user-facing performance degradations at Internet scale.

HERMES starts from the user perspective rather than from control-plane events, operator telemetry, or outage reports. It combines NDT latency, throughput, and packet-loss measurements with forward and inferred reverse paths to identify when groups of users in the same network and metro experience a statistically significant degradation and to localize the network entities most likely associated with the event.

The system targets degradations that affect users but may remain invisible to existing public observatories, including persistent congestion, routing detours, degraded interconnections, metro-level disruptions, and reverse-path problems that do not necessarily produce a visible BGP event or complete outage.

## Paper & citation

HERMES is described in our ACM SIGCOMM 2026 paper — **[HERMES: Repurposing User-Driven Speed Tests to Monitor the Internet](docs/hermes-paper.pdf)** ([doi.org/10.1145/3789240.3829129](https://doi.org/10.1145/3789240.3829129)):

> HERMES is the first *open* system that uses publicly available M-Lab speed tests — data that has existed for years but has not previously been used to automatically detect and explain end-user performance degradations at scale. HERMES combines statistical techniques to detect performance degradation with novel tomography methods and forward and reverse path measurements to localize the source of a problem. Despite relying only on public data, HERMES matches a reimplementation of a large cloud provider's monitoring system for 94.5% of events and surfaces 11× more publicly discussed events than existing public observatories.

**If you find HERMES useful in your research or work, please cite it:**

```bibtex
@inproceedings{salamatian2026hermes,
  title     = {{HERMES}: Repurposing User-Driven Speed Tests to Monitor the Internet},
  author    = {Salamatian, Loqman and Vermeulen, Kevin and Choffnes, Dave and Katz-Bassett, Ethan and Gill, Phillipa},
  booktitle = {ACM SIGCOMM 2026 Conference (SIGCOMM '26)},
  year      = {2026},
  publisher = {Association for Computing Machinery},
  address   = {New York, NY, USA},
  doi       = {10.1145/3789240.3829129},
  url       = {https://doi.org/10.1145/3789240.3829129},
}
```

GitHub's "Cite this repository" button (top-right) is backed by [`CITATION.cff`](CITATION.cff). The paper PDF ([`docs/hermes-paper.pdf`](docs/hermes-paper.pdf)) is © the authors, licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

## Try it without cloud access

HERMES's localization stage (Phase D: greedy set-cover tomography, path-local fallback, multi-granularity cover, reroute-vs-congestion verdicts) runs fully offline on a shipped sample: one real day (2026-12-01) of M-Lab data for clients in Brazil (1.04 million measurement rows, 217 anomalous client groups), 6.3 MB in [`src/hermes/samples/`](src/hermes/samples/). No Google account, credentials or network access are needed.

**With Docker** (any machine with Docker; the build needs network access once, the run does not):

```bash
git clone https://github.com/m-lab/hermes.git && cd hermes
docker build -t hermes-pipeline .
docker run --rm --network none --entrypoint hermes-offline-demo hermes-pipeline
```

**With Python 3.14:**

```bash
pip install -e .
hermes-offline-demo                 # --out <dir> also saves the four outputs as JSON
```

The demo calls the same functions the nightly pipeline calls and checks its four outputs, row for row, against the tables the BigQuery pipeline wrote for the same input. A successful run ends like this:

```
  Check against the BigQuery pipeline's output for the same input:
    OK   correlation_hyperedges_tomography_v2         175/175 rows
    OK   correlation_culprits_multigranularity        142/142 rows
    OK   correlation_entity_stats_multigranularity    834/834 rows
    OK   temporal_path_verdicts                       227/227 rows

  All outputs match.
```

Any difference is reported per table and the command exits with status 1. We verified the Docker steps above on a fresh Debian 12 VM with no Google credentials, running the container with `--network none`. The sample's [`manifest.json`](src/hermes/samples/phase_d_2026-12-01_BR/manifest.json) records where the data comes from; [`scripts/build_offline_sample.py`](scripts/build_offline_sample.py) regenerates it (that step needs BigQuery access).

The earlier stages (steps 01–05: joining speed tests with traceroutes, anomaly detection, path mapping) are BigQuery SQL and need the data access below.

## Data access

HERMES reads M-Lab's measurement data from BigQuery and writes its results back to BigQuery. Running it needs three things.

1. **M-Lab data access (free).** Join the [M-Lab Discuss group](https://groups.google.com/a/measurementlab.net/g/discuss) with the Google account you will use. Membership grants query access to the `measurement-lab` project, and queries billed there are free. Details: [M-Lab BigQuery quickstart](https://www.measurementlab.net/data/docs/bq/quickstart/).
2. **A Google Cloud project of your own, with billing enabled, selected with `HERMES_PROJECT=<your-project>`. This is required outside M-Lab.** The pipeline creates and writes tables, which `measurement-lab` does not allow, so its jobs run in your project and are billed to you. Without `HERMES_PROJECT` it targets M-Lab's own deployment, `mlab-collaboration`, which outside accounts cannot use: it then stops at startup and says so, instead of failing later with `403 ... bigquery.jobs.create permission in project mlab-collaboration`. With it set, every HERMES dataset (`hermes_union`, `hermes`, `ix_data`) resolves in your project; the `measurement-lab.*` sources are never retargeted. In production one date reads roughly 450 GiB, so budget a few dollars per date at on-demand pricing.
3. **Credentials** for that account: `gcloud auth application-default login`, or a service-account key mounted as shown below.

**What works without any cloud access:** the [offline demo](#try-it-without-cloud-access) and the offline test suite, which covers the statistical UDFs, golden SQL/Python fixtures and query rendering: `PYTHONPATH=src pytest -m "not bq" tests`.

**Setting up a fresh project:** HERMES does not create its own tables. [`docs/initial_configuration.md`](docs/initial_configuration.md) walks through it, and [`scripts/init_project.sh`](scripts/init_project.sh) creates the three datasets and 28 tables from schemas exported from M-Lab's deployment, and loads the two static reference tables, including M-Lab's metro polygons (`hermes.metro_polygons_v2`, downloaded from a GitHub release and checksum-verified).

Discuss-group membership covers every M-Lab source HERMES reads (`ndt.ndt7_union`, `ndt.scamper1`, `ndt_raw.hopannotation2`, `revtr_raw.revtr1`, `autojoin_autoload_v2_ndt.scamper2_union`): verified 2026-12-02 from an ordinary Google account with no other M-Lab access. Until you join, queries fail with `User does not have bigquery.jobs.create permission in project measurement-lab`; membership can take a few minutes to take effect.

## Run HERMES with Docker

The whole pipeline ships as a container — this is the fastest way to run it. Full setup (service-account keys, cache volume, cron) is in **[README-docker.md](README-docker.md)**; the short version:

```bash
# 1. Build the image (from the repo root)
docker build -t hermes-pipeline:latest .

# 2. Provide credentials + tokens
mkdir -p /etc/hermes /data/hermes-cache
cp /path/to/service-account-key.json /etc/hermes/
cat > /etc/hermes/hermes.env <<'EOF'
HERMES_PROJECT=your-gcp-project   # see "Data access" above
IPINFO_TOKEN=your-token-here
EOF

# 3. Run (defaults to the last 2 days — ideal for a daily cron)
docker run --rm \
  --env-file /etc/hermes/hermes.env \
  -e GOOGLE_APPLICATION_CREDENTIALS=/app/credentials.json \
  -v /etc/hermes/service-account-key.json:/app/credentials.json:ro \
  -v /data/hermes-cache:/app/cache \
  hermes-pipeline
```

On a GCE VM with an attached service account, drop the key mount and the `GOOGLE_APPLICATION_CREDENTIALS` line. To process a specific range, append pipeline flags, e.g. `hermes-pipeline --start-date 2026-05-17 --end-date 2026-05-23`. See **[README-docker.md](README-docker.md)** for the persistent cache, first-run behavior, and cron examples.

## What HERMES Is

HERMES is both a research system and an operational measurement pipeline.

- As a performance-monitoring system, it turns noisy, irregular, user-initiated speed tests into statistically supported evidence of user-facing degradation.
- As a path-measurement system, it associates performance observations with forward and reverse path context whenever those measurements are available.
- As a localization system, it applies complementary tomography methods to identify the network entities and links most strongly associated with a degradation.
- As a public observatory, it exposes detected events, affected user groups, supporting measurements, paths, and inferred sources through public datasets and dashboards that researchers and operators can inspect.

HERMES does not claim definitive causal attribution. Instead, it narrows each degradation to a transparent, evidence-backed set of likely responsible entities and reports whether the available evidence supports a localized, ambiguous, or unresolved conclusion.

## Core Ideas

### User Groups

HERMES groups measurements into user groups defined by the source AS, source metro, and destination M-Lab site. Including the destination site ensures that HERMES compares measurements that are likely to traverse similar paths, while grouping users by AS and metro captures operationally meaningful regional degradations without treating problems affecting a single household, device, or connection as wider Internet events.

HERMES only analyzes a user group when it has sufficient measurement density to support robust inference. Its filtering criteria include:

- At least 25 speed tests during the baseline window.
- At least 5 distinct client IP addresses.
- Controls that prevent a single IP address from dominating the group.
- Geographic consistency checks that remove implausibly located measurements.

These requirements reduce the likelihood that HERMES mistakes individual-user artifacts for network-wide degradations.

### Performance Signals

HERMES detects degradations using latency, throughput, and packet loss relative to a recent historical baseline for each user group.

For latency, HERMES identifies statistically significant increases that also exceed a minimum effect-size threshold, preventing small but statistically detectable changes from being classified as meaningful events.

For throughput, HERMES compares the full baseline and event-day distributions using Wasserstein distance and the Mann–Whitney U test. It additionally requires a meaningful decrease in throughput, accounting for the multimodal and variable nature of user-initiated speed-test measurements.

For packet loss, HERMES identifies unusually high loss relative to the user group's baseline. Because packet loss measurements can be sensitive to local wireless conditions and other end-host effects, HERMES interprets them alongside the other performance and path signals rather than treating every isolated loss observation as a network event.

### Bidirectional Path Context

For localization, HERMES constructs path-level context around each affected user group using:

- Forward traceroutes from M-Lab servers toward clients.
- Inferred reverse paths from clients back toward M-Lab servers, when available.
- IP-to-AS, IP-to-metro, organization, and IXP metadata.

This bidirectional view is central to HERMES. Forward and reverse Internet paths are frequently asymmetric, and many user-facing degradations involve entities that appear only on one direction of the path. HERMES therefore analyzes the two directions separately rather than assuming that one direction represents the other.

### Tomography-Based Localization

Once HERMES detects an anomalous user group, it uses two complementary tomography methods to identify likely sources.

Temporal tomography compares paths observed during the event with paths observed during the baseline period. It identifies entities whose path involvement changes during the event, making it particularly useful for degradations involving rerouting, link disappearance, or avoidance of previously used infrastructure.

Correlation tomography compares affected and unaffected user groups and identifies entities whose presence is strongly associated with degraded performance. It is particularly useful when the responsible entity remains on the path throughout both the baseline and event periods, as can occur during congestion or other performance degradations that do not trigger a routing change.

HERMES combines candidates identified across path directions and network granularities, including ASes, metros, IXPs, and AS–metro links. Based on the strength and consistency of the available evidence, it classifies each event as localized, ambiguous, or unresolved.

## Acknowledgements

HERMES uses IP geolocation data generously provided by **[IPinfo](https://ipinfo.io)**. We gratefully acknowledge IPinfo for supporting this research by making high-quality IP-to-geolocation data available.

HERMES is built on measurements from **[Measurement Lab (M-Lab)](https://www.measurementlab.net)**, whose open NDT speed-test platform makes this work possible.
