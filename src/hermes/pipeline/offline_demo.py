"""Run HERMES's Phase-D localization offline on a shipped sample — no cloud access.

Phase D turns the day's anomalous and healthy paths into culprits: the greedy
set-cover over edges (§4.3), its path-local fallback, the multi-granularity cover
(edge → node → AS → metro → IXP) and the reroute-vs-congestion verdicts. In
production it reads four query results from BigQuery and writes four tables. This
demo reads the same four inputs from Parquet files and calls the **same** compute
functions the nightly pipeline calls (``compute_culprits``,
``build_hyperedge_rows``, ``compute_multigranularity``,
``verdicts_from_prevalences``), so it exercises the deployed code, not a copy.

The shipped sample is one real day of M-Lab data restricted to one client country
(see the sample's ``manifest.json``). Its ``expected/`` directory holds what the
BigQuery pipeline wrote for the same input; the demo checks that the offline run
reproduces it row for row.

Usage::

    hermes-offline-demo                      # run the shipped sample and check it
    hermes-offline-demo --out results/       # also write the four outputs as JSON
    hermes-offline-demo --sample <dir>       # another sample with the same layout

In Docker (the image's default entrypoint expects credentials, so bypass it)::

    docker run --rm --entrypoint hermes-offline-demo hermes-pipeline
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import sys
from collections import Counter
from pathlib import Path
from typing import Any

import pandas as pd

from hermes.pipeline import correlation_tomography as ct
from hermes.pipeline import temporal_verdict as tv

logger = logging.getLogger(__name__)

SAMPLES = Path(__file__).resolve().parent.parent / "samples"
DEFAULT_SAMPLE = SAMPLES / "phase_d_2026-12-01_BR"

#: Output name -> BigQuery table it corresponds to in production.
OUTPUTS = {
    "hyperedges": "correlation_hyperedges_tomography_v2",
    "multigranularity": "correlation_culprits_multigranularity",
    "entity_stats": "correlation_entity_stats_multigranularity",
    "verdicts": "temporal_path_verdicts",
}


def run_sample(sample: Path) -> dict[str, list[dict]]:
    """Compute the four Phase-D outputs from a sample directory's Parquet inputs."""
    manifest = json.loads((sample / "manifest.json").read_text())
    day = manifest["day"]
    edges = pd.read_parquet(sample / "edges.parquet")
    all_edges = pd.read_parquet(sample / "all_edges.parquet")
    prevalences = pd.read_parquet(sample / "prevalences.parquet")

    def load_hops() -> pd.DataFrame:
        return pd.read_parquet(sample / "unexplained_hops.parquet")

    culprits = ct.compute_culprits(edges, load_hops, day)
    hyperedges = ct.build_hyperedge_rows(culprits, all_edges)
    multigran, entity_stats = ct.compute_multigranularity(edges, all_edges, load_hops, day)
    # Production reads the culprits back from correlation_hyperedges_tomography_v2,
    # which holds exactly the hyperedge rows written above.
    culprit_edges = tv.culprit_edges_from_pairs(
        (h["anomalous_src_dst_pairs_impacted"], h["edge_asn_metro"]) for h in hyperedges
    )
    verdicts = tv.verdicts_from_prevalences(prevalences, culprit_edges, day)
    return {
        "hyperedges": hyperedges,
        "multigranularity": multigran,
        "entity_stats": entity_stats,
        "verdicts": verdicts,
    }


def _normalize(value: Any) -> Any:
    """Canonical form for comparison: numpy scalars unwrapped, floats rounded to 12
    significant digits, NaN/inf as None, and None-valued keys dropped (BigQuery
    returns every schema column, so a key the code never set reads back as None).

    Integral floats become ints. pandas turns an integer column with gaps into
    float64 (``iteration_number`` is 2.0 once path-local rows, which have none, join
    the frame); BigQuery stores that 2.0 in its INTEGER column and returns 2. The
    values agree, so the comparison is on value, not on Python type."""
    if hasattr(value, "item") and not isinstance(value, (list, dict, str)):
        value = value.item()
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        rounded = float(f"{value:.12g}")
        return int(rounded) if rounded.is_integer() else rounded
    if isinstance(value, dict):
        out = {k: _normalize(v) for k, v in value.items()}
        return {k: v for k, v in out.items() if v is not None}
    if hasattr(value, "tolist"):  # numpy arrays (list columns read from Parquet)
        value = value.tolist()
    if isinstance(value, (list, tuple)):
        return [_normalize(v) for v in value]
    return value


def _canonical(rows: list[dict]) -> Counter[str]:
    return Counter(json.dumps(_normalize(r), sort_keys=True, default=str) for r in rows)


def compare(actual: list[dict], expected: list[dict]) -> tuple[int, int, int]:
    """Return (matched, only_in_actual, only_in_expected) row counts (order-insensitive)."""
    a, e = _canonical(actual), _canonical(expected)
    matched = sum((a & e).values())
    return matched, sum((a - e).values()), sum((e - a).values())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--sample", type=Path, default=DEFAULT_SAMPLE, help="sample directory")
    parser.add_argument("--out", type=Path, help="write the four outputs here as JSON")
    parser.add_argument("--no-check", action="store_true", help="skip the comparison")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")

    manifest = json.loads((args.sample / "manifest.json").read_text())
    print(f"HERMES offline demo — sample {args.sample.name}")
    print(f"  {manifest['description']}")
    results = run_sample(args.sample)

    if args.out:
        args.out.mkdir(parents=True, exist_ok=True)
        for name, rows in results.items():
            path = args.out / f"{OUTPUTS[name]}.json"
            path.write_text(json.dumps(_normalize(rows), indent=1, sort_keys=True, default=str))
        print(f"  wrote {len(results)} outputs to {args.out}/")

    anomalous = len(ct.anomalous_pairs_of(pd.read_parquet(args.sample / "edges.parquet")))
    verdicts = Counter(r["verdict"] for r in results["verdicts"])
    print(f"\n  anomalous client groups:        {anomalous}")
    print(f"  culprit edges (set cover):      {len(results['hyperedges'])}")
    print(f"  multi-granularity culprits:     {len(results['multigranularity'])}")
    print(f"  entity statistics:              {len(results['entity_stats'])}")
    print(f"  temporal verdicts:              {dict(sorted(verdicts.items()))}")

    if args.no_check:
        return 0
    print("\n  Check against the BigQuery pipeline's output for the same input:")
    ok = True
    for name, table in OUTPUTS.items():
        expected = json.loads((args.sample / "expected" / f"{table}.json").read_text())
        matched, extra, missing = compare(results[name], expected)
        good = extra == 0 and missing == 0
        ok &= good
        status = "OK  " if good else "DIFF"
        detail = "" if good else f"  ({extra} only offline, {missing} only in BigQuery)"
        print(f"    {status} {table:<44} {matched}/{len(expected)} rows{detail}")
    print("\n  " + ("All outputs match." if ok else "MISMATCH — see above."))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
