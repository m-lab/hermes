#!/usr/bin/env python3
"""Condense the HOIHO A/D staging runs into small, durable evidence tables.

Each validation date has two step 04-07 outputs that share one step 02/03 run
(see run_ab_dates.sh): arm A = the step 04 of main at the time (frozen
hermes.geolocation), arm D = feat/hoiho-reenable (HOIHO refreshed + admissibility).
The full copies are ~100 GiB per arm and date; these tables keep what the claims
in docs/reference/hoiho-validation-2026-11.md rest on:

  hoiho_ev_rows          rows per (date, arm)                       -- equal-rows claim
  hoiho_ev_hop_summary   hops per (date, arm, direction, geo_source,
                         distance_rtt_check)                         -- speed-of-light claim
  hoiho_ev_changed_addr  forward addresses whose source or location
                         differs between arms, with both locations and
                         step 04's RTT verdict on each               -- relocation claim
  hoiho_ev_site_rtt      per-(address, M-Lab site) 10th-percentile RTT
                         for those addresses                          -- re-derivation

Writes only hermes_staging. Every statement is dry-run first and the total is
capped (--max-gib). Usage:

    python scripts/validation/hoiho/build_evidence_tables.py --dry-run
    python scripts/validation/hoiho/build_evidence_tables.py
"""

from __future__ import annotations

import argparse
import sys

from google.cloud import bigquery

PROJECT = "mlab-collaboration"
ST = f"{PROJECT}.hermes_staging"

#: date -> (arm A suffix, arm D suffix, shared step-03 copy suffix)
RUNS = {
    "2026-11-16": ("abd_20261116_A", "abd_20261116_D", "abd_20261116_r1"),
    "2026-11-19": ("abd_20261119_A", "abd_20261119_D", "abd_20261119_r1"),
    "2026-11-21": ("hoiho_20261121_off", "hoiho_20261121_gated2", "hoiho_20261121_r1"),
    "2026-11-23": ("abd_20261123_A", "abd_20261123_D", "abd_20261123_r1"),
}


def _union(parts: list[str]) -> str:
    return "\nUNION ALL\n".join(parts)


def rows_sql() -> str:
    return f"CREATE OR REPLACE TABLE `{ST}.hoiho_ev_rows` AS\n" + _union(
        [
            f"SELECT DATE '{d}' AS date, '{arm}' AS arm, COUNT(*) AS n "
            f"FROM `{ST}.events_with_as_and_geoloc_{sfx}` WHERE partition_date = '{d}'"
            for d, (a, dd, _) in RUNS.items()
            for arm, sfx in (("A", a), ("D", dd))
        ]
    )


def hop_summary_sql() -> str:
    parts = []
    for d, (a, dd, _) in RUNS.items():
        for arm, sfx in (("A", a), ("D", dd)):
            for direction, col in (
                ("fwd", "forward_updated_node_details"),
                ("rev", "reverse_updated_node_details"),
            ):
                parts.append(
                    f"""SELECT DATE '{d}' AS date, '{arm}' AS arm, '{direction}' AS direction,
  h.geo_source, h.distance_rtt_check, COUNT(*) AS hops
FROM `{ST}.events_with_as_and_geoloc_{sfx}` e, UNNEST(e.{col}) h
WHERE e.partition_date = '{d}'
GROUP BY 4, 5"""
                )
    return f"CREATE OR REPLACE TABLE `{ST}.hoiho_ev_hop_summary` AS\n" + _union(parts)


def changed_addr_sql() -> str:
    parts = []
    for d, (a, dd, r1) in RUNS.items():
        hops = _union(
            [
                f"""SELECT '{arm}' AS arm, h.addr, h.rdns_name,
    h.latitude AS lat, h.longitude AS lon, h.geo_source AS src, h.place
  FROM `{ST}.events_with_as_and_geoloc_{sfx}` e, UNNEST(e.forward_updated_node_details) h
  WHERE e.partition_date = '{d}' AND h.addr IS NOT NULL AND h.addr != '*'"""
                for arm, sfx in (("A", a), ("D", dd))
            ]
        )
        parts.append(
            f"""(
WITH h AS ({hops}),
-- One location per (arm, address), chosen deterministically: an address can carry
-- several across its hops (e.g. one observation refuted, another not). The most
-- frequent (source, location) wins, ties broken by value; n_locations keeps count.
loc AS (
  SELECT arm, addr, src, lat, lon, place, COUNT(*) AS n, MAX(rdns_name) AS rdns
  FROM h GROUP BY arm, addr, src, lat, lon, place),
per AS (
  SELECT arm, addr, SUM(n) AS hop_obs, COUNT(*) AS n_locations, MAX(rdns) AS rdns,
    ARRAY_AGG(STRUCT(src, lat, lon, place)
      ORDER BY n DESC, src, lat, lon, place LIMIT 1)[OFFSET(0)] AS top
  FROM loc GROUP BY arm, addr),
per_flat AS (
  SELECT arm, addr, hop_obs, n_locations, rdns,
    top.src AS src, top.lat AS lat, top.lon AS lon, top.place AS place
  FROM per),
chg AS (
  SELECT a.addr, a.rdns, a.hop_obs,
    a.n_locations AS n_locations_a, b.n_locations AS n_locations_d,
    a.src AS src_a, a.place AS place_a, a.lat AS lat_a, a.lon AS lon_a,
    b.src AS src_d, b.place AS place_d, b.lat AS lat_d, b.lon AS lon_d,
    ST_DISTANCE(ST_GEOGPOINT(a.lon, a.lat), ST_GEOGPOINT(b.lon, b.lat)) / 1000 AS km
  FROM per_flat a JOIN per_flat b ON a.addr = b.addr AND a.arm = 'A' AND b.arm = 'D'
  WHERE IFNULL(a.src, '~') != IFNULL(b.src, '~')
     OR IFNULL(ST_DISTANCE(ST_GEOGPOINT(a.lon, a.lat), ST_GEOGPOINT(b.lon, b.lat)), 0) > 1000),
q AS (
  SELECT n.addr, t.dst_site, MIN(t.dst_lat) AS site_lat, MIN(t.dst_lon) AS site_lon,
    ARRAY_AGG(n.rtts ORDER BY n.rtts)[OFFSET(CAST(FLOOR(0.1 * (COUNT(*) - 1)) AS INT64))] AS rtt_q10
  FROM `{ST}.transient_events_union_{r1}` t, UNNEST(t.node_details) n
  WHERE t.partition_date = '{d}' AND n.ttl > 1 AND n.rtts > 0 AND t.dst_lat IS NOT NULL
    AND n.addr IN (SELECT addr FROM chg)
  GROUP BY n.addr, t.dst_site HAVING COUNT(*) >= 3),
-- Every location an address carries in each arm, each with its own RTT verdict, so
-- "fixed" / "regressed" need not depend on which location represents the address.
locv AS (
  SELECT l.arm, l.addr, l.src, l.lat, l.lon, l.place, l.n,
    LOGICAL_OR(l.lat IS NOT NULL AND q.rtt_q10 * 100
      < ST_DISTANCE(ST_GEOGPOINT(l.lon, l.lat),
                    ST_GEOGPOINT(q.site_lon, q.site_lat)) / 1000 - 100) AS refuted
  FROM loc l JOIN q USING (addr)
  GROUP BY 1, 2, 3, 4, 5, 6, 7),
locs AS (
  SELECT addr,
    ARRAY_AGG(IF(arm = 'A', STRUCT(src, lat, lon, place, n, refuted), NULL) IGNORE NULLS
      ORDER BY n DESC, src, lat, lon) AS locations_a,
    ARRAY_AGG(IF(arm = 'D', STRUCT(src, lat, lon, place, n, refuted), NULL) IGNORE NULLS
      ORDER BY n DESC, src, lat, lon) AS locations_d
  FROM locv GROUP BY addr)
SELECT DATE '{d}' AS date, c.*,
  COUNT(q.dst_site) AS n_sites,
  MIN(q.rtt_q10) AS min_rtt_q10,
  ARRAY_AGG(q.dst_site IGNORE NULLS ORDER BY q.rtt_q10, q.dst_site LIMIT 1)[SAFE_OFFSET(0)]
    AS nearest_site,
  LOGICAL_OR(c.lat_a IS NOT NULL AND q.rtt_q10 * 100
    < ST_DISTANCE(ST_GEOGPOINT(c.lon_a, c.lat_a),
                  ST_GEOGPOINT(q.site_lon, q.site_lat)) / 1000 - 100) AS ref_a,
  LOGICAL_OR(c.lat_d IS NOT NULL AND q.rtt_q10 * 100
    < ST_DISTANCE(ST_GEOGPOINT(c.lon_d, c.lat_d),
                  ST_GEOGPOINT(q.site_lon, q.site_lat)) / 1000 - 100) AS ref_d,
  ARRAY_AGG(IF(q.dst_site IS NULL, NULL,
    STRUCT(q.dst_site, q.site_lat, q.site_lon, q.rtt_q10)) IGNORE NULLS) AS site_rtt,
  -- one row per address in locs, so ANY_VALUE is exact here
  ANY_VALUE(l.locations_a) AS locations_a,
  ANY_VALUE(l.locations_d) AS locations_d
FROM chg c LEFT JOIN q USING (addr) LEFT JOIN locs l USING (addr)
GROUP BY {
                ", ".join(
                    f"c.{x}"
                    for x in (
                        "addr",
                        "rdns",
                        "hop_obs",
                        "n_locations_a",
                        "n_locations_d",
                        "src_a",
                        "place_a",
                        "lat_a",
                        "lon_a",
                        "src_d",
                        "place_d",
                        "lat_d",
                        "lon_d",
                        "km",
                    )
                )
            }
)"""
        )
    return f"CREATE OR REPLACE TABLE `{ST}.hoiho_ev_changed_addr` AS\n" + _union(parts)


def site_rtt_sql() -> str:
    return f"""CREATE OR REPLACE TABLE `{ST}.hoiho_ev_site_rtt` AS
SELECT c.date, c.addr, s.dst_site, s.site_lat, s.site_lon, s.rtt_q10
FROM `{ST}.hoiho_ev_changed_addr` c, UNNEST(c.site_rtt) s"""


#: (table, builder, reads an earlier evidence table -- cannot be dry-run before it exists)
STATEMENTS = [
    ("hoiho_ev_rows", rows_sql, False),
    ("hoiho_ev_hop_summary", hop_summary_sql, False),
    ("hoiho_ev_changed_addr", changed_addr_sql, False),
    ("hoiho_ev_site_rtt", site_rtt_sql, True),
]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-gib", type=float, default=250.0)
    ap.add_argument("--only", nargs="+", help="build only these tables")
    args = ap.parse_args()
    statements = [s for s in STATEMENTS if not args.only or s[0] in args.only]
    client = bigquery.Client(project=PROJECT)

    total = 0.0
    for name, build, derived in statements:
        if derived:
            print(f"{name:24s} reads hoiho_ev_changed_addr only (a few MiB)", flush=True)
            continue
        sql = build()
        dry = client.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True))
        gib = dry.total_bytes_processed / 2**30
        total += gib
        print(f"{name:24s} dry run {gib:7.1f} GiB", flush=True)
    cost = total / 1024 * 6.25
    print(f"{'TOTAL':24s}         {total:7.1f} GiB (~${cost:.2f}), billed to {PROJECT}")
    if total > args.max_gib:
        sys.exit(f"refusing: {total:.1f} GiB > --max-gib {args.max_gib}")
    if args.dry_run:
        return

    for name, build, _ in statements:
        job = client.query(build())
        job.result()
        table = client.get_table(f"{ST}.{name}")
        print(
            f"built {name}: {table.num_rows:,} rows, {table.num_bytes / 2**20:.1f} MiB, "
            f"billed {job.total_bytes_billed / 2**30:.1f} GiB",
            flush=True,
        )


if __name__ == "__main__":
    main()
