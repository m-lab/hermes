#!/usr/bin/env python3
"""Print the HOIHO A/D validation results from the compact evidence tables.

Reads only hermes_staging.hoiho_ev_* (built by build_evidence_tables.py) and the
small events_explained_daily copies, so it costs megabytes. Every number in
docs/reference/hoiho-validation-2026-11.md comes from this script.

    python scripts/validation/hoiho/report_evidence.py
"""

from __future__ import annotations

from build_evidence_tables import PROJECT, RUNS, ST  # type: ignore[import-not-found]
from google.cloud import bigquery

SUMMARY = f"""
WITH rows_ AS (
  SELECT date, MAX(IF(arm = 'A', n, NULL)) AS rows_a, MAX(IF(arm = 'D', n, NULL)) AS rows_d
  FROM `{ST}.hoiho_ev_rows` GROUP BY date),
rev AS (
  SELECT date,
    100 * SUM(IF(arm = 'A' AND distance_rtt_check = 'Above threshold', hops, 0))
      / SUM(IF(arm = 'A', hops, 0)) AS rev_above_a,
    100 * SUM(IF(arm = 'D' AND distance_rtt_check = 'Above threshold', hops, 0))
      / SUM(IF(arm = 'D', hops, 0)) AS rev_above_d
  FROM `{ST}.hoiho_ev_hop_summary` WHERE direction = 'rev' GROUP BY date),
loc AS (
  SELECT date,
    (SELECT LOGICAL_OR(refuted) FROM UNNEST(locations_a)) AS a_ref,
    (SELECT LOGICAL_OR(refuted) FROM UNNEST(locations_d)) AS d_ref,
    (SELECT SUM(IF(refuted, n, 0)) FROM UNNEST(locations_a)) AS a_ref_hops,
    (SELECT SUM(IF(refuted, n, 0)) FROM UNNEST(locations_d)) AS d_ref_hops
  FROM `{ST}.hoiho_ev_changed_addr` WHERE n_sites > 0),
rel AS (
  SELECT date,
    COUNTIF(a_ref AND NOT d_ref) AS fixed,
    COUNTIF(d_ref AND NOT a_ref) AS regressed,
    COUNTIF(a_ref AND d_ref) AS both,
    SUM(a_ref_hops) AS ref_hops_a, SUM(d_ref_hops) AS ref_hops_d
  FROM loc GROUP BY date)
SELECT * FROM rows_ JOIN rev USING (date) JOIN rel USING (date) ORDER BY date
"""


def culprit_sql(date: str, a: str, d: str) -> str:
    def orgs(sfx: str) -> str:
        return f"""SELECT src_group_label, dst_site, ip_version,
      TO_JSON_STRING(ARRAY_AGG(DISTINCT IFNULL(source_events_org, '<none>')
        ORDER BY IFNULL(source_events_org, '<none>'))) AS orgs
    FROM `{ST}.events_explained_daily_{sfx}` WHERE partition_date = '{date}' GROUP BY 1, 2, 3"""

    return f"""
WITH a AS ({orgs(a)}), d AS ({orgs(d)})
SELECT COUNT(*) AS n_keys, COUNTIF(a.orgs != d.orgs) AS n_changed
FROM a JOIN d USING (src_group_label, dst_site, ip_version)"""


def main() -> None:
    client = bigquery.Client(project=PROJECT)
    print(
        f"{'date':10s} {'rows A=D':>9s} {'rev above A->D (%)':>20s} {'fixed':>6s} "
        f"{'regr.':>6s} {'both':>5s} {'fwd hops on refuted loc A->D':>30s} {'culprit chg':>12s}"
    )
    for r in client.query(SUMMARY).result():
        a, d, _ = RUNS[str(r.date)]
        cul = next(iter(client.query(culprit_sql(str(r.date), a, d)).result()))
        print(
            f"{r.date!s:10s} {str(r.rows_a == r.rows_d):>9s} "
            f"{r.rev_above_a:>9.2f} -> {r.rev_above_d:<7.2f} {r.fixed:>6d} {r.regressed:>6d} "
            f"{r.both:>5d} {r.ref_hops_a:>14,} -> {r.ref_hops_d:<12,} "
            f"{cul['n_changed']:>4d}/{cul['n_keys']:<6d}"
        )


if __name__ == "__main__":
    main()
