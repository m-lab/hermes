"""Build the offline Phase-D sample shipped in src/hermes/samples/ (needs M-Lab access).

Uses the pipeline's own code, unmodified, so the sample's expected outputs are what
the nightly pipeline produces:

1. ``setup``     copy one country's rows of events_with_as_and_geoloc for DAY into a
                 throwaway dataset (7-day default expiry). Reads the whole partition
                 once: ~92 GiB for 2026-12-01, billed to mlab-collaboration.
2. ``download``  run the four Phase-D input queries against it and save them as Parquet.
3. ``phase_d``   run the BigQuery Phase D into the throwaway dataset, with the same
                 calls as union._run_tomography_worker.
4. ``read_back`` read the four output tables back as ``expected/*.json``.
5. ``cleanup``   delete the throwaway dataset.

Usage (from the repo root, as an identity that can create datasets in
mlab-collaboration)::

    PYTHONPATH=src python scripts/build_offline_sample.py \
        src/hermes/samples/phase_d_2026-12-01_BR scripts/schemas [step]

Write ``manifest.json`` by hand afterwards (day, filter, reference commit, date), and
regenerate whenever Phase D's output changes: tests/test_offline_demo.py fails until
the expected files match the code again.
"""

import datetime as dt
import json
import os
import pathlib
import sys

from google.cloud import bigquery

from hermes.pipeline import correlation_tomography as ct
from hermes.pipeline import temporal_verdict
from hermes.pipeline.tomography import run_tomography

PROJECT = "mlab-collaboration"
DAY = "2026-12-01"
COUNTRY = os.environ.get("HERMES_SAMPLE_COUNTRY", "BR")
# Throwaway dataset. Override with HERMES_SAMPLE_DATASET: BigQuery streaming inserts
# fail for minutes into a table deleted and recreated under the same name.
DS = os.environ.get("HERMES_SAMPLE_DATASET", "ae_sample_20261201")
OUT = pathlib.Path(sys.argv[1])
SCHEMAS = pathlib.Path(sys.argv[2])
STEP = sys.argv[3] if len(sys.argv) > 3 else "all"

c = bigquery.Client(project=PROJECT)
OUTPUTS = [
    "correlation_hyperedges_tomography_v2",
    "correlation_culprits_multigranularity",
    "correlation_entity_stats_multigranularity",
    "temporal_path_verdicts",
]


def setup():
    ds = bigquery.Dataset(f"{PROJECT}.{DS}")
    ds.location = "US"
    ds.default_table_expiration_ms = 7 * 24 * 3600 * 1000
    ds.description = "Throwaway: AE offline sample generation (2026-12-02). Safe to delete."
    c.create_dataset(ds, exists_ok=True)
    q = f"""CREATE OR REPLACE TABLE `{PROJECT}.{DS}.events_with_as_and_geoloc`
      PARTITION BY partition_date OPTIONS(require_partition_filter=TRUE) AS
      SELECT * FROM `{PROJECT}.hermes_union.events_with_as_and_geoloc`
      WHERE partition_date = '{DAY}' AND src_country = '{COUNTRY}'"""
    dry = c.query(q, job_config=bigquery.QueryJobConfig(dry_run=True))
    print(f"copy query: {dry.total_bytes_processed / 2**30:.1f} GiB")
    c.query(q).result()
    for t in OUTPUTS:
        fields = json.loads((SCHEMAS / f"hermes_union.{t}.json").read_text())
        schema = [bigquery.SchemaField.from_api_repr(f) for f in fields]
        table = bigquery.Table(f"{PROJECT}.{DS}.{t}", schema=schema)
        table.time_partitioning = bigquery.TimePartitioning(field="partition_date")
        c.create_table(table, exists_ok=True)
    sample = f"{PROJECT}.{DS}.events_with_as_and_geoloc"
    q = f"SELECT COUNT(*) n FROM `{sample}` WHERE partition_date = '{DAY}'"
    n = next(iter(c.query(q).result())).n
    print(f"sample rows: {n}")


INPUTS = {
    "edges": "06_correlation_tomography_prepare_union.sql",
    "unexplained_hops": "06_correlation_tomography_unexplained_hops_union.sql",
    "all_edges": "06_correlation_tomography_all_edges_union.sql",
    "prevalences": "05_temporal_edge_prevalences_union.sql",
}


def download():
    OUT.mkdir(parents=True, exist_ok=True)
    for name, sql_file in INPUTS.items():
        sql = ct._load_dataset_query(sql_file, {"DAY": DAY}, project_id=PROJECT, dataset=DS)
        assert f"{DS}.events_with_as_and_geoloc" in sql, sql_file
        df = ct._read_df(c.query(sql))
        df.to_parquet(OUT / f"{name}.parquet", index=False)
        print(f"{name}: {len(df):,} rows")


def run_phase_d():
    # Same calls as union._run_tomography_worker.
    run_tomography(
        dt.date.fromisoformat(DAY),
        backend="python",
        project_id=PROJECT,
        write_multigranularity=True,
        dataset=DS,
    )
    if not temporal_verdict.verdicts_exist(c, DAY, project_id=PROJECT, dataset=DS):
        rows = temporal_verdict.compute_temporal_verdicts(c, DAY, project_id=PROJECT, dataset=DS)
        temporal_verdict.write_verdicts(c, rows, project_id=PROJECT, dataset=DS)


def read_back():
    exp = OUT / "expected"
    exp.mkdir(parents=True, exist_ok=True)
    for t in OUTPUTS:
        rows = [
            dict(r)
            for r in c.query(
                f"SELECT * FROM `{PROJECT}.{DS}.{t}` WHERE partition_date = '{DAY}'"
            ).result()
        ]
        with open(exp / f"{t}.json", "w") as f:
            json.dump(rows, f, default=str, sort_keys=True)
        print(f"expected {t}: {len(rows)} rows")


def cleanup():
    c.delete_dataset(f"{PROJECT}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"deleted {PROJECT}.{DS}")


steps = {
    "setup": setup,
    "download": download,
    "phase_d": run_phase_d,
    "read_back": read_back,
    "cleanup": cleanup,
}
for name in steps if STEP == "all" else [STEP]:
    steps[name]()
