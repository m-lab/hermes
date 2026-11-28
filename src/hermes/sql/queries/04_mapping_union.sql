--------------------------------------------------------------------------------
-- HERMES (union) mapping: lookup tables + hop enrichment + final output
--
-- Inputs:
-- - `${PROJECT}.${DS}.transient_events_union` (partition_date = ${DAY})
-- - `measurement-lab.ndt_raw.hopannotation2`
-- - Various hermes lookup tables (as_metadata, rdns, geoloc, ip_to_as, ixp_members)
--
-- Output:
-- - `${PROJECT}.${DS}.events_with_as_and_geoloc`
--
-- This is a multi-statement BigQuery script. Temp tables created early on
-- remain visible to the final INSERT statement.
--------------------------------------------------------------------------------
-- @requires-udf: snapshot_is_complete
-- @requires-udf: hoiho_admissibility

-- ============================================================================
-- Reusable lookup temp tables
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Reference-snapshot selection rule (applies to every lookup below)
--
-- The reference tables come in two kinds, and each needs its own rule:
--
--   FULL SNAPSHOTS -- every key present at every snapshot date: as_metadata,
--   ix_data.ixp_members, and hermes.unified_ip_to_as[_ipv6] per `source`
--   (RouteViews pfx2as dumps of ~1.0-1.13M v4 prefixes; IXP member /32s). Use ONE
--   snapshot date per table (per source) = the latest COMPLETE snapshot dated
--   <= ${DAY}, and only the keys present in it. A key absent from that snapshot
--   was not announced / not a member on that date, so it must NOT be filled in
--   from another snapshot.
--
--   INCREMENTAL CACHES -- a key is written on the day it is looked up, so each
--   partition holds only that day's keys: unified_ip_to_geoloc[_ipv6] and
--   unified_ip_to_rdns[_ipv6]. Use, PER KEY, the latest row dated <= ${DAY}.
--   "Dated" means when the row was OBSERVED, which is not always its
--   partition_date: the rDNS enricher labels a row with the run's target date
--   but records the real lookup time in `timestamp`, so a backfill (and ~7M
--   existing rows) carry a past partition_date for a lookup made later. rDNS
--   rows are therefore dated by COALESCE(DATE(timestamp), partition_date).
--
-- The previous rule ("partition closest to ${DAY}", per key) let FUTURE rows win:
-- for ${DAY} = 2026-09-01, 1.23M of 2.48M winning prefixes came from snapshots
-- taken after the day, and because it ran per key, a more-specific prefix that
-- had been withdrawn kept winning longest-prefix match from whichever old
-- snapshot still had it (181K winners were > 90 days stale). Results also
-- depended on when the job ran: a snapshot appended later changed old dates.
--
-- Fallback: if nothing is dated <= ${DAY} (a backfill before the first
-- snapshot), the EARLIEST available snapshot/row is used. That is future data,
-- so it is recorded rather than silent: geo_partition_date / ixp_partition_date
-- in the output then exceed partition_date, and _extracted_prefixes carries the
-- prefix snapshot actually used in as_partition_date.
-- ----------------------------------------------------------------------------

-- 1) AS metadata as of ${DAY} (IP-version agnostic). FULL snapshots (one row per
--    ASN per date: 116K-121K ASNs at 2024-06-10, 2025-06-10, 2026-06-01 and
--    2026-07-01), so ONE snapshot date for the whole table, never a per-ASN mix.
CREATE TEMP TABLE _closest_as_metadata AS
WITH snapshots AS (
  SELECT
    partition_date,
    n,
    snapshot_is_complete(n, ARRAY_CONCAT(
      IFNULL(ARRAY_AGG(n) OVER (ORDER BY partition_date ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING), []),
      IFNULL(ARRAY_AGG(n) OVER (ORDER BY partition_date ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING), [])
    )) AS is_complete
  FROM (
    SELECT partition_date, COUNT(*) AS n
    FROM `${PROJECT}.hermes.as_metadata`
    WHERE partition_date IS NOT NULL
    GROUP BY partition_date
  )
),
chosen AS (
  SELECT COALESCE(
           MAX(IF(partition_date <= DATE '${DAY}', partition_date, NULL)),
           MIN(partition_date)   -- backfill before the first snapshot (2024-06-10)
         ) AS snapshot_date
  FROM snapshots
  WHERE is_complete
)
SELECT *
FROM (
  SELECT
    m.*,
    -- one row per ASN within a snapshot today; the guard stays deterministic
    -- should a snapshot ever be loaded twice.
    ROW_NUMBER() OVER (
      PARTITION BY m.asn
      ORDER BY m.cone.numberPrefixes DESC, m.asnName ASC, m.rank ASC
    ) AS rn
  FROM `${PROJECT}.hermes.as_metadata` m
  JOIN chosen c ON m.partition_date = c.snapshot_date
)
WHERE rn = 1;

-- 2) rDNS entry as of ${DAY} — UNION of IPv4 and IPv6 sources. INCREMENTAL cache
--    (each daily partition holds only the ~100-150K IPs resolved that day; of the
--    126K IPs in 2026-10-20, none is in 2026-10-19), so the rule is PER IP: the
--    latest row dated <= ${DAY}; a future row only when the IP has no other row
--    (backfill fallback: the EARLIEST future row).
--    Undated v4 rows (13.5M; `timestamp` is NULL on them too) have no vintage to
--    compare: they are non-future candidates, used after every dated past row.
-- A row is dated by obs_date = COALESCE(DATE(timestamp), partition_date): the
-- enricher writes partition_date = the run's TARGET date but `timestamp` = the
-- actual lookup time, so on a backfill (and on ~7M existing rows) a lookup made
-- after ${DAY} is labelled with a partition_date <= ${DAY}. Ranking on the label
-- presented that future answer as a past observation; obs_date ranks it as the
-- future row it is. Rows with no timestamp fall back to partition_date.
-- Resilience: among NON-FUTURE rows, prefer one that actually HAS a hostname, so
-- an empty rDNS row never shadows a known hostname for the same IP. That
-- preference does not reach into the future: a future hostname never beats a
-- past empty answer.
CREATE TEMP TABLE _closest_rdns AS
SELECT * EXCEPT(rn, obs_date) FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY ip_address
      ORDER BY
        (CASE WHEN obs_date > DATE '${DAY}' THEN 1 ELSE 0 END) ASC,
        (CASE WHEN hostname IS NULL OR hostname = '' THEN 1 ELSE 0 END) ASC,
        (CASE WHEN obs_date IS NULL THEN 1 ELSE 0 END) ASC,
        -- past tier: latest first; future tier: earliest first.
        ABS(DATE_DIFF(obs_date, DATE '${DAY}', DAY)) ASC,
        -- total order for duplicate rows of one IP within a partition.
        timestamp DESC, hostname ASC, partition_date DESC
    ) AS rn
  FROM (
    SELECT *, COALESCE(DATE(timestamp), partition_date) AS obs_date
    FROM (
      SELECT *, 'v4' AS ip_version
      FROM `${PROJECT}.hermes.unified_ip_to_rdns`
      UNION ALL
      SELECT *, 'v6' AS ip_version
      FROM `${PROJECT}.hermes.unified_ip_to_rdns_ipv6`
    )
  )
)
WHERE rn = 1;

-- 3) Geo entry as of ${DAY} — UNION of IPv4 and IPv6 sources. INCREMENTAL cache
--    (daily partitions of the IPs geolocated that day, plus periodic bulk loads), so
--    the rule is PER IP: the latest row dated <= ${DAY}. Only an IP with no such row
--    falls back to its EARLIEST future row, and that is visible in the output as
--    geo_partition_date > partition_date. No maximum age: an IP is re-geolocated
--    only when it is seen again, so an age cap would drop coverage, not refresh it.
--    (Of the 154K IPs in the 2026-10-20 v4 partition, 3.6% are also in 10-19 and
--    60% in some earlier partition.)
-- Resilience: among NON-FUTURE rows, prefer one that actually HAS a location, so
-- an empty/NULL geoloc row never shadows a known one for the same IP; a future
-- location never beats a past empty one.
CREATE TEMP TABLE _closest_geo AS
SELECT * EXCEPT(rn) FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY ip_address
      ORDER BY
        (CASE WHEN partition_date > DATE '${DAY}' THEN 1 ELSE 0 END) ASC,
        (CASE WHEN city IS NULL AND city_ip_info IS NULL AND metro IS NULL THEN 1 ELSE 0 END) ASC,
        -- undated rows (none today) only after every dated past row.
        (CASE WHEN partition_date IS NULL THEN 1 ELSE 0 END) ASC,
        -- past tier: latest first; future tier: earliest first.
        ABS(DATE_DIFF(partition_date, DATE '${DAY}', DAY)) ASC,
        -- total order for duplicate rows of one IP within a partition.
        geoloc_snapshot_date DESC, score DESC,
        lat_ip_info ASC, lon_ip_info ASC, lat ASC, lon ASC,
        metro ASC, city_ip_info ASC, city ASC, country_ip_info ASC, country ASC
    ) AS rn
  FROM (
    SELECT *, 'v4' AS ip_version
    FROM `${PROJECT}.hermes.unified_ip_to_geoloc`
    UNION ALL
    SELECT *, 'v6' AS ip_version
    FROM `${PROJECT}.hermes.unified_ip_to_geoloc_ipv6`
  )
)
WHERE rn = 1;

-- 3b) Destination metro — derive a canonical `city-region-cc` metro string for
--     each distinct destination coordinate. M-Lab servers are not present in the
--     per-IP geoloc cache, so the destination hop (ttl = 1) would otherwise have
--     no `metro`.
--
--     Uses ${METRO_POLYGONS} (metro_polygons_v2): ordinary positive geometry, so
--     the match is ST_COVERS, NOT the old `NOT ST_CONTAINS` against inverted
--     polygons. ST_COVERS rather than ST_CONTAINS because cells share boundaries
--     and a point exactly on one must still match.
--
--     No country constraint is needed. v2 cells are clipped to their own country
--     and tile each country's land disjointly, so a land coordinate is covered by
--     exactly one cell globally. Verified on 60,142 real source coordinates
--     (2026-08-08): 59,218 matched exactly one cell, 0 matched more than one, and
--     0 spanned two countries.
--
--     `metro` is taken straight from the table -- one naming authority, no
--     consumer re-CONCATs it.
CREATE TEMP TABLE _dst_metro AS
WITH dst_coords AS (
  SELECT DISTINCT dst_lat, dst_lon
  FROM `${PROJECT}.${DS}.transient_events_union`
  WHERE partition_date = '${DAY}'
    AND dst_lat IS NOT NULL AND dst_lon IS NOT NULL
)
-- Single pass: join every cell within the coastal tolerance, then let the ORDER BY
-- express the preference. ST_COVERS first, so a containing cell always wins; the
-- seed distance only decides among non-containing cells. Deliberately ONE CTE and
-- ONE spatial join: the earlier covered/nearby/join formulation added CTEs and a
-- second join to a statement that already had 67, and BigQuery rejected the whole
-- script with "Not enough resources for query planning - too many subqueries".
--
-- ST_DWITHIN(...,100000) is a superset of ST_COVERS (a containing cell is at
-- distance 0), so one join covers both cases. Beyond 100 km the point gets no cell
-- rather than a metro thousands of km away, which is what the old table did.
SELECT
  d.dst_lat,
  d.dst_lon,
  COALESCE(
    ARRAY_AGG(mp.metro ORDER BY
      ST_COVERS(mp.polygon, ST_GEOGPOINT(d.dst_lon, d.dst_lat)) DESC,
      ST_DISTANCE(ST_GEOGPOINT(d.dst_lon, d.dst_lat),
                  ST_GEOGPOINT(mp.seed_lon, mp.seed_lat)),
      mp.metro_id
      LIMIT 1)[SAFE_OFFSET(0)],
    'Unknown-NA-Unknown'
  ) AS dst_metro
FROM dst_coords d
LEFT JOIN `${METRO_POLYGONS}` mp
  ON ST_DWITHIN(mp.polygon, ST_GEOGPOINT(d.dst_lon, d.dst_lat), 100000)
GROUP BY 1, 2;

-- 4) Extracted prefixes — IPv4 + IPv6 combined (stateless, no accumulation)
CREATE TEMP TABLE _extracted_prefixes AS
WITH
-- IXP membership as of ${DAY}. ix_data.ixp_members is a sequence of FULL
-- snapshots (~57-94K member IPs per date, one row per IP), so ONE snapshot date is
-- used for every IP: the latest complete one <= ${DAY}, else the earliest
-- (backfill; ixp_partition_date > partition_date in the output then flags it).
-- The old per-IP "closest date" rule let an IP that left an IXP stay an IXP hop
-- from whichever snapshot still listed it, and pulled future members into old
-- dates.
ixp_snapshots AS (
  SELECT
    partition_date,
    snapshot_is_complete(n, ARRAY_CONCAT(
      IFNULL(ARRAY_AGG(n) OVER (ORDER BY partition_date ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING), []),
      IFNULL(ARRAY_AGG(n) OVER (ORDER BY partition_date ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING), [])
    )) AS is_complete
  FROM (
    SELECT partition_date, COUNT(*) AS n
    FROM `${PROJECT}.ix_data.ixp_members`
    WHERE partition_date IS NOT NULL
    GROUP BY partition_date
  )
),
ixp_ranked AS (
  SELECT
    ipv4,
    asn,
    name,
    partition_date,
    -- one row per IP within a snapshot today; total order in case of duplicates.
    ROW_NUMBER() OVER (PARTITION BY ipv4 ORDER BY asn ASC, name ASC) AS rank
  FROM `${PROJECT}.ix_data.ixp_members`
  WHERE partition_date = (
    SELECT COALESCE(
             MAX(IF(partition_date <= DATE('${DAY}'), partition_date, NULL)),
             MIN(partition_date))
    FROM ixp_snapshots
    WHERE is_complete
  )
),
-- Annotation-derived prefixes (measured on or before ${DAY}) take precedence over
-- RouteViews below. Only the MOST RECENT annotation date per prefix is kept: a
-- CIDR re-annotated with another origin ASN within the month window must not
-- keep its stale origin as an equal-mask candidate, where the downstream
-- tiebreak (customer cone, then ASN) rather than recency would pick between
-- them. Several ASNs on that latest date (MOAS) all survive.
hop_prefixes_dated AS (
  SELECT DISTINCT
    CASE
      WHEN ix.ipv4 IS NOT NULL
        THEN CONCAT(REGEXP_EXTRACT(hop.id, r'_([0-9]+\.[0-9]+\.[0-9]+\.[0-9]+)$'), '/32')
      ELSE raw.Annotations.Network.CIDR
    END AS ip_prefix,
    CASE
      WHEN ix.ipv4 IS NOT NULL THEN ix.asn
      ELSE raw.Annotations.Network.ASNumber
    END AS asn,
    NET.IP_FROM_STRING(
      CASE
        WHEN ix.ipv4 IS NOT NULL
          THEN REGEXP_EXTRACT(hop.id, r'_([0-9]+\.[0-9]+\.[0-9]+\.[0-9]+)$')
        ELSE REGEXP_EXTRACT(raw.Annotations.Network.CIDR, r'(.*)/')
      END
    ) AS network_bin,
    CASE
      WHEN ix.ipv4 IS NOT NULL THEN 32
      ELSE CAST(REGEXP_EXTRACT(raw.Annotations.Network.CIDR, r'/(.*)') AS INT64)
    END AS mask,
    IFNULL(ix.name, 'None') AS ixp,
    ix.partition_date AS ixp_partition_date,
    hop.date AS annotation_date
  FROM `measurement-lab.ndt_raw.hopannotation2` hop
  LEFT JOIN (
    SELECT ipv4, asn, name, partition_date
    FROM ixp_ranked
    WHERE rank = 1
  ) ix
    ON ix.ipv4 = REGEXP_EXTRACT(hop.id, r'_([0-9]+\.[0-9]+\.[0-9]+\.[0-9]+)$')
  WHERE date BETWEEN DATE_SUB(DATE('${DAY}'), INTERVAL 1 MONTH) AND '${DAY}'
),
hop_prefixes AS (
  SELECT * EXCEPT (annotation_date, latest_annotation_date)
  FROM (
    SELECT
      *,
      MAX(annotation_date) OVER (PARTITION BY ip_prefix) AS latest_annotation_date
    FROM hop_prefixes_dated
  )
  WHERE annotation_date = latest_annotation_date
),
-- Prefix -> AS as of ${DAY}. unified_ip_to_as[_ipv6] is an append-only stack of
-- FULL snapshots, one series per `source`: RouteViews pfx2as dumps (v4: 21 dates
-- 2025-05-28..2026-10-13, ~1.0-1.13M prefixes each, 98-99% of each snapshot's
-- prefixes also in the previous one) and IXP member /32s (copied from
-- ix_data.ixp_members, on their own dates). The two series are dated
-- independently, so the snapshot is chosen PER SOURCE: the latest complete
-- snapshot <= ${DAY}, and only that snapshot's rows are candidates. A prefix absent
-- from it was not announced on that date and must not come back from an older
-- snapshot -- the old per-prefix "closest date" rule let withdrawn
-- more-specifics keep winning longest-prefix match.
--
-- snapshot_is_complete drops truncated loads (RouteViews v4 2025-10-17 holds
-- 20,000 prefixes against ~1.06M around it; with the plain "latest <= ${DAY}"
-- rule every date up to 2025-10-29 would have mapped almost nothing). That
-- partition should also be reloaded upstream.
--
-- Before the first complete snapshot (RouteViews v4 2025-05-28, v6 2025-07-13;
-- the pipeline has dates from 2025-01-25) the EARLIEST snapshot is used and
-- as_partition_date records it, so the use of future data stays visible.
--
-- Undated rows (v4: 1,007,669 RouteViews + 60,038 'IXPs' /32s) are NOT used.
-- Their vintage is unknown but older than every dated snapshot: their overlap
-- with dated RouteViews peaks at 2025-06-09 and falls monotonically after it,
-- and the 'IXPs' rows match the 2025-02-19 ixp_members list best. Used as a
-- per-prefix fallback they would resurrect ~183K prefixes absent from the
-- current snapshot -- exactly the withdrawn-prefix bug -- and every ${DAY} has a
-- dated snapshot to use instead.
--
-- All rows of the chosen snapshot survive, so a MOAS/AS_SET prefix still keeps
-- every origin as a candidate for the cone tiebreak downstream.
as_snapshots AS (
  SELECT
    ip_version,
    source,
    partition_date,
    snapshot_is_complete(n, ARRAY_CONCAT(
      IFNULL(ARRAY_AGG(n) OVER (
        PARTITION BY ip_version, source ORDER BY partition_date
        ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING), []),
      IFNULL(ARRAY_AGG(n) OVER (
        PARTITION BY ip_version, source ORDER BY partition_date
        ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING), [])
    )) AS is_complete
  FROM (
    SELECT 'v4' AS ip_version, source, partition_date, COUNT(*) AS n
    FROM `${PROJECT}.hermes.unified_ip_to_as`
    WHERE partition_date IS NOT NULL
    GROUP BY source, partition_date
    UNION ALL
    SELECT 'v6' AS ip_version, source, partition_date, COUNT(*) AS n
    FROM `${PROJECT}.hermes.unified_ip_to_as_ipv6`
    WHERE partition_date IS NOT NULL
    GROUP BY source, partition_date
  )
),
as_chosen AS (
  SELECT
    ip_version,
    source,
    COALESCE(
      MAX(IF(partition_date <= DATE '${DAY}', partition_date, NULL)),
      MIN(partition_date)   -- backfill before the first complete snapshot
    ) AS snapshot_date
  FROM as_snapshots
  WHERE is_complete
  GROUP BY ip_version, source
),
unified_data_v4 AS (
  SELECT
    u.ip_prefix,
    u.asn,
    NET.IP_FROM_STRING(REGEXP_EXTRACT(u.ip_prefix, r'(.*)/')) AS network_bin,
    CAST(REGEXP_EXTRACT(u.ip_prefix, r'/(.*)') AS INT64) AS mask,
    IFNULL(u.ixp, 'None') AS ixp,
    u.partition_date AS as_partition_date
  FROM `${PROJECT}.hermes.unified_ip_to_as` u
  JOIN as_chosen c
    ON c.ip_version = 'v4'
   AND u.source = c.source
   AND u.partition_date = c.snapshot_date
),
extracted_prefixes_v4 AS (
  SELECT
    COALESCE(ed.ip_prefix, ud.ip_prefix) AS ip_prefix,
    COALESCE(ed.asn, ud.asn) AS asn,
    COALESCE(ed.network_bin, ud.network_bin) AS network_bin,
    COALESCE(ed.mask, ud.mask) AS mask,
    IFNULL(COALESCE(ed.ixp, ud.ixp), 'None') AS ixp,
    ed.ixp_partition_date,
    'v4' AS ip_version,
    -- the snapshot that supplied this candidate; NULL when the hop's own
    -- hopannotation2 annotation (measured <= ${DAY}) supplied it.
    IF(ed.network_bin IS NULL, ud.as_partition_date, NULL) AS as_partition_date
  FROM hop_prefixes ed
  FULL OUTER JOIN unified_data_v4 ud
    ON ed.network_bin = ud.network_bin
   AND ed.mask = ud.mask
),
-- Same per-source snapshot rule as unified_data_v4 above; see that comment.
extracted_prefixes_v6 AS (
  SELECT
    u.ip_prefix,
    u.asn,
    NET.IP_FROM_STRING(REGEXP_EXTRACT(u.ip_prefix, r'(.*)/')) AS network_bin,
    CAST(REGEXP_EXTRACT(u.ip_prefix, r'/(.*)') AS INT64) AS mask,
    IFNULL(u.ixp, 'None') AS ixp,
    CAST(NULL AS DATE) AS ixp_partition_date,
    'v6' AS ip_version,
    u.partition_date AS as_partition_date
  FROM `${PROJECT}.hermes.unified_ip_to_as_ipv6` u
  JOIN as_chosen c
    ON c.ip_version = 'v6'
   AND u.source = c.source
   AND u.partition_date = c.snapshot_date
)
SELECT * FROM extracted_prefixes_v4
UNION ALL
SELECT * FROM extracted_prefixes_v6;

-- 5) HOIHO geo-by-rDNS lookup, DEDUPED to the distinct set of hop rDNS names.
--    The `hermes.geolocation` (HOIHO) join matches on a REGEXP-normalized hostname
--    (a computed expression, not a hash key), so running it per hop-occurrence
--    (~185M rows in node_with_geo_info) was step 04's single biggest cost
--    (~160 min / ~227 slot-hours of one child). Here we run that REGEXP join ONCE
--    per DISTINCT rdns_name (~a few million), then node_with_geo_info / its reverse
--    counterpart equijoin back on the plain `rdns_name` column (hash-joinable).
--    Output is identical: this LEFT JOIN keeps non-matches (a single NULL-geo row
--    per rdns_name) AND any hostname fan-out, and we key on the RAW rdns_name, so
--    broadcasting on rdns_name reproduces the original per-hop rows exactly
--    (including trailing-dot variants, which each match via the same REGEXP).
CREATE TEMP TABLE _rdns_geo AS
WITH distinct_rdns AS (
  SELECT DISTINCT rdns_name FROM (
    SELECT node.rdns_name AS rdns_name
    FROM `${PROJECT}.${DS}.transient_events_union` t,
         UNNEST(t.node_details) AS node
    WHERE t.partition_date = '${DAY}'
    UNION ALL
    SELECT rdns.hostname AS rdns_name
    FROM `${PROJECT}.${DS}.transient_events_union` t,
         UNNEST(t.reverse_node_details) AS reverse_node
    LEFT JOIN _closest_rdns rdns
      ON rdns.ip_address = reverse_node.hop_ip
    WHERE t.partition_date = '${DAY}'
  )
  WHERE rdns_name IS NOT NULL
),
ranked AS (
  SELECT
    r.rdns_name,
    geo.lat,
    geo.lon,
    geo.place,
    geo.clli,
    geo.metro,
    geo.cc,
    geo.hostname,
    ROW_NUMBER() OVER (
      PARTITION BY r.rdns_name
      ORDER BY
        -- HOIHO emits SEVERAL rows per hostname (coord-less duplicates plus one
        -- or more coordinate guesses, e.g. a "winchester.tn" host resolving to
        -- both Winchester-TN and Winchester-VA). Keep exactly ONE so a hop is
        -- never duplicated into multiple node_details entries. Prefer the most
        -- informative candidate — a coord-bearing / more-populated row always
        -- beats a sparse one...
        ( CAST(geo.lat IS NOT NULL AND geo.lon IS NOT NULL AS INT64)
        + CAST(geo.clli IS NOT NULL AS INT64)
        + CAST(geo.place IS NOT NULL AS INT64)
        + CAST(geo.metro IS NOT NULL AS INT64)
        + CAST(geo.cc IS NOT NULL AS INT64) ) DESC,
        -- ...then break ties alphabetically for a deterministic single winner.
        geo.place ASC, geo.clli ASC, geo.metro ASC, geo.cc ASC,
        geo.lat ASC, geo.lon ASC, geo.hostname ASC
    ) AS rn
  FROM distinct_rdns r
  LEFT JOIN `${GEOLOCATION}` geo
    ON REGEXP_REPLACE(r.rdns_name, r'\.$', '') = REGEXP_REPLACE(geo.hostname, r'\.$', '')
)
SELECT rdns_name, lat, lon, place, clli, metro, cc, hostname
FROM ranked
WHERE rn = 1;

-- ============================================================================
-- 5a) Address -> ASN / IXP, once for every forward and reverse hop address.
--    Longest-prefix match; overlap ties go to the larger CAIDA customer cone, then
--    the smaller ASN. This used to be computed twice inside _mapping_result (one
--    copy per direction, identical per IP); it is a temp table so the HOIHO
--    admissibility check below can use each hop's AS before validation runs.
CREATE TEMP TABLE _addr_asn AS
WITH addrs AS (
  SELECT DISTINCT node.addr AS ip
  FROM `${PROJECT}.${DS}.transient_events_union` t, UNNEST(t.node_details) AS node
  WHERE t.partition_date = '${DAY}'
  UNION DISTINCT
  SELECT DISTINCT node.hop_ip
  FROM `${PROJECT}.${DS}.transient_events_union` t, UNNEST(t.reverse_node_details) AS node
  WHERE t.partition_date = '${DAY}'
),
v4 AS (
  SELECT ip, asn, ixp, mask, ixp_partition_date
  FROM (
    SELECT
      m.ip, m.asn, m.ixp, m.mask, m.ixp_partition_date,
      ROW_NUMBER() OVER (
        PARTITION BY m.ip
        ORDER BY
          m.mask DESC,                    -- most-specific prefix wins
          -- prefix overlap (two same-length prefixes, e.g. MOAS): prefer the
          -- network with the largest CAIDA customer cone, then the smallest ASN,
          -- so the pick is stable/deterministic instead of an arbitrary tie.
          -- numberPrefixes, NOT numberAsns: numberAsns is 1 for nearly every
          -- leaf network, so it tied constantly and threw the decision to the
          -- smallest-ASN fallback. That is how 2402:8100::/32 (Vodafone Idea,
          -- cone 747 prefixes) lost to Google's AS36040 (cone 80) on 36040 <
          -- 38266. This is still a heuristic -- "bigger network wins" -- but it
          -- discriminates, where numberAsns did not.
          cam.cone.numberPrefixes DESC,
          SAFE_CAST(m.asn AS INT64) ASC
      ) AS rn
    FROM (
      SELECT ip, asn, ixp, mask, ixp_partition_date
      FROM (
        SELECT *, NET.SAFE_IP_FROM_STRING(ip) & NET.IP_NET_MASK(4, mask) AS network_bin
        FROM addrs, UNNEST(GENERATE_ARRAY(8, 32)) mask
        WHERE BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(ip)) = 4
      )
      JOIN _extracted_prefixes extracted_prefixes USING (network_bin, mask)
      WHERE extracted_prefixes.ip_version = 'v4'
    ) m
    LEFT JOIN _closest_as_metadata cam ON CAST(m.asn AS STRING) = cam.asn
  )
  WHERE rn = 1
),
v6 AS (
  SELECT ip, asn, ixp, mask, ixp_partition_date
  FROM (
    SELECT
      m.ip, m.asn, m.ixp, m.mask, m.ixp_partition_date,
      ROW_NUMBER() OVER (
        PARTITION BY m.ip
        ORDER BY
          m.mask DESC,
          cam.cone.numberPrefixes DESC,    -- overlap tie: largest customer cone
          SAFE_CAST(m.asn AS INT64) ASC    -- then smallest ASN (deterministic)
      ) AS rn
    FROM (
      SELECT ip, asn, ixp, mask, ixp_partition_date
      FROM (
        SELECT *, NET.SAFE_IP_FROM_STRING(ip) & NET.IP_NET_MASK(16, mask) AS network_bin
        FROM addrs, UNNEST(GENERATE_ARRAY(8, 128)) mask
        WHERE BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(ip)) = 16
      )
      JOIN _extracted_prefixes extracted_prefixes USING (network_bin, mask)
      WHERE extracted_prefixes.ip_version = 'v6'
    ) m
    LEFT JOIN _closest_as_metadata cam ON CAST(m.asn AS STRING) = cam.asn
  )
  WHERE rn = 1
)
SELECT * FROM v4
UNION ALL
SELECT * FROM v6;

-- 5b0) Per-(address, M-Lab site) RTT evidence, forward hops only: the exact,
--    deterministic 10th-percentile RTT over >= 3 traceroutes from that site, plus
--    one hostname per address. Read by the HOIHO admissibility check (5c) and by
--    _hop_geo_validation (5b), so both judge a location on the same evidence.
CREATE TEMP TABLE _hop_site_rtt AS
WITH obs AS (
  SELECT t.dst_site, t.dst_lat, t.dst_lon, n.addr, n.rdns_name, n.rtts,
    MIN(n.rdns_name) OVER (PARTITION BY n.addr) AS addr_rdns
  FROM `${PROJECT}.${DS}.transient_events_union` t, UNNEST(t.node_details) AS n
  WHERE t.partition_date = '${DAY}'
    AND n.ttl > 1 AND n.addr != '*' AND n.rtts > 0
    AND t.dst_lat IS NOT NULL AND t.dst_lon IS NOT NULL
)
SELECT
  addr, dst_site,
  MIN(dst_lat) AS site_lat,
  MIN(dst_lon) AS site_lon,
  ARRAY_AGG(rtts ORDER BY rtts)[OFFSET(CAST(FLOOR(0.1 * (COUNT(*) - 1)) AS INT64))] AS rtt_q10,
  ANY_VALUE(addr_rdns) AS addr_rdns
FROM obs
GROUP BY addr, dst_site
HAVING COUNT(*) >= 3;

-- 5c) Which HOIHO row may each hop use? One row per (address, hostname) whose
--    hostname HOIHO matched, kept only when admissible (udfs/hoiho_admissibility):
--    * with coordinates: the only location, within 100 km of the IPinfo/RIPE one,
--      or in a city where the hop's AS -- or, failing that, the hostname's
--      operator (_domain_operator) -- has a PeeringDB facility AND no site's RTT
--      refutes it; never for a hostname naming an address pool. `basis` says
--      which, and becomes geo_source.
--    * without coordinates (CLLI/country-only, most HOIHO rows): kept for its
--      labels when its country does not contradict the IPinfo/RIPE one. basis is
--      NULL: the coordinates, and so geo_source, come from IPinfo/RIPE.
--    Keyed on the address too because the facility check needs the hop's AS. One
--    row per (addr, rdns_name), since _rdns_geo has one row per rdns_name.
CREATE TEMP TABLE _hop_hostnames AS
SELECT DISTINCT node.addr AS addr, node.rdns_name
FROM `${PROJECT}.${DS}.transient_events_union` t, UNNEST(t.node_details) AS node
WHERE t.partition_date = '${DAY}' AND node.rdns_name IS NOT NULL
UNION DISTINCT
SELECT DISTINCT reverse_node.hop_ip, rdns.hostname
FROM `${PROJECT}.${DS}.transient_events_union` t,
     UNNEST(t.reverse_node_details) AS reverse_node
JOIN _closest_rdns rdns ON rdns.ip_address = reverse_node.hop_ip
WHERE t.partition_date = '${DAY}' AND rdns.hostname IS NOT NULL;

-- Operator of each hostname domain, inferred from the day's hops: the AS that
-- originates most addresses whose hostname is under that registered domain
-- (level3.net -> 3356, cogentco.com -> 174). Only clear cases count: at least 20
-- addresses and a 60% share, so a reseller or hosting domain is not attributed.
-- Lets the facility check reach interfaces numbered from a CUSTOMER's space, e.g.
-- telecom-egy.edge4.marseille1.level3.net (a Telecom Egypt address).
CREATE TEMP TABLE _domain_operator AS
WITH d AS (
  SELECT DISTINCT hoiho_registered_domain(h.rdns_name) AS domain, h.addr, a.asn
  FROM _hop_hostnames h
  JOIN _addr_asn a ON a.ip = h.addr
  WHERE a.asn IS NOT NULL AND hoiho_registered_domain(h.rdns_name) IS NOT NULL
),
counts AS (
  SELECT domain, asn, COUNT(DISTINCT addr) AS n FROM d GROUP BY domain, asn
)
SELECT
  domain,
  ARRAY_AGG(asn ORDER BY n DESC, SAFE_CAST(asn AS INT64) LIMIT 1)[OFFSET(0)] AS operator_asn,
  SUM(n) AS n_addrs,
  MAX(n) / SUM(n) AS share
FROM counts
GROUP BY domain
HAVING SUM(n) >= 20 AND MAX(n) / SUM(n) >= 0.6;

CREATE TEMP TABLE _hoiho_by_addr AS
WITH pairs AS (
  SELECT addr, rdns_name FROM _hop_hostnames
),
refuted AS (
  SELECT p.addr, p.rdns_name,
    LOGICAL_OR(rtt_refutes_location(q.rtt_q10, g.lat, g.lon, q.site_lat, q.site_lon)) AS rtt_refuted
  FROM pairs p
  JOIN _rdns_geo g ON g.rdns_name = p.rdns_name AND g.lat IS NOT NULL AND g.lon IS NOT NULL
  JOIN _hop_site_rtt q ON q.addr = p.addr
  GROUP BY p.addr, p.rdns_name
),
scored AS (
  SELECT
    p.addr, p.rdns_name,
    g.lat, g.lon, g.place, g.clli, g.metro, g.cc, g.hostname,
    hoiho_pool_hostname(g.hostname, p.addr) AS pool,
    IF(ip.lat_ip_info IS NOT NULL AND ip.lon_ip_info IS NOT NULL, ip.lat_ip_info, ip.lat) AS alt_lat,
    IF(ip.lat_ip_info IS NOT NULL AND ip.lon_ip_info IS NOT NULL, ip.lon_ip_info, ip.lon) AS alt_lon,
    COALESCE(ip.country_ip_info, ip.country) AS alt_cc,
    hoiho_facility_match(g.place, cam.facilities.city_cc) AS facility,
    hoiho_facility_match(g.place, ocam.facilities.city_cc) AS operator_facility,
    r.rtt_refuted
  FROM pairs p
  JOIN _rdns_geo g ON g.rdns_name = p.rdns_name AND g.hostname IS NOT NULL
  LEFT JOIN _closest_geo ip ON ip.ip_address = p.addr
  LEFT JOIN _addr_asn a ON a.ip = p.addr
  LEFT JOIN _closest_as_metadata cam ON cam.asn = CAST(a.asn AS STRING)
  LEFT JOIN _domain_operator op ON op.domain = hoiho_registered_domain(g.hostname)
  LEFT JOIN _closest_as_metadata ocam ON ocam.asn = CAST(op.operator_asn AS STRING)
  LEFT JOIN refuted r ON r.addr = p.addr AND r.rdns_name = p.rdns_name
)
SELECT * EXCEPT (pool, alt_lat, alt_lon, alt_cc, facility, operator_facility, rtt_refuted)
FROM (
  SELECT *,
    hoiho_basis(lat, lon, alt_lat, alt_lon, pool, facility, operator_facility, rtt_refuted)
      AS basis
  FROM scored
)
WHERE basis IS NOT NULL
   OR ((lat IS NULL OR lon IS NULL) AND NOT pool
       AND (cc IS NULL OR alt_cc IS NULL OR UPPER(cc) = UPPER(alt_cc)));

-- 5b) Router geolocation validation (forward evidence, per address)
-- ============================================================================
-- A location is REFUTED when a hop's RTT cannot cover the distance to it and back:
-- RTT * 100 km < geodesic(server, location) - 100 km, i.e. 200 km/ms in fibre (2/3 c),
-- straight line, with a fixed 100 km slack for metro-centroid and site-metadata error.
-- This is a per-hop bound: it depends only on this hop's location, unlike the old
-- path-cumulative bound, where one mislocated hop failed every hop after it.
--
-- Evidence is per (address, M-Lab site): the 10th-percentile RTT over >= 3 traceroutes
-- that day, so a single deflated sample cannot refute a location. When the database
-- location (HOIHO > IPinfo > RIPE IPmap, the same priority as below) is refuted:
--   * the router answers within 1.5 ms of some site (radius <= 150 km): use that
--     server's location ('server_proximity', the single-radius idea of RIPE IPmap);
--   * else another source's candidate that no site refutes ('rtt_checked_<source>':
--     NOT REFUTED, which is weaker than verified);
--   * else no location ('refuted'). The hop keeps its AS for AS-level analysis.
-- Only refuted addresses get a row. Reverse hops reuse the decision (same address,
-- same device); revTr hop RTTs are not used as evidence.
CREATE TEMP TABLE _hop_geo_validation AS
WITH site_q AS (
  -- evidence computed once in _hop_site_rtt (5b0), shared with 5c
  SELECT addr, dst_site, site_lat, site_lon, rtt_q10 FROM _hop_site_rtt
),
candidates AS (
  SELECT a.addr, c.rank, c.source, c.lat, c.lon
  FROM (SELECT addr, ANY_VALUE(addr_rdns) AS rdns_name FROM _hop_site_rtt GROUP BY addr) a
  LEFT JOIN _hoiho_by_addr geo ON geo.addr = a.addr AND geo.rdns_name = a.rdns_name
  LEFT JOIN _closest_geo ip ON ip.ip_address = a.addr
  CROSS JOIN UNNEST([
    STRUCT(1 AS rank, 'hoiho' AS source, geo.lat AS lat, geo.lon AS lon),
    STRUCT(2, 'ipinfo', ip.lat_ip_info, ip.lon_ip_info),
    STRUCT(3, 'ripe_ipmap', ip.lat, ip.lon)
  ]) AS c
  WHERE c.lat IS NOT NULL AND c.lon IS NOT NULL
),
cand_check AS (
  SELECT c.addr, c.rank, c.source, c.lat, c.lon,
    LOGICAL_OR(rtt_refutes_location(q.rtt_q10, c.lat, c.lon, q.site_lat, q.site_lon)) AS refuted
  FROM candidates c
  JOIN site_q q USING (addr)
  GROUP BY c.addr, c.rank, c.source, c.lat, c.lon
),
-- One physical device cannot be at two places whose RTT disks do not overlap. Such an
-- address is in use at several locations (anycast or reused addressing), so no single
-- replacement is right: it is not validated here (the per-observation guard below
-- still removes an impossible location from an individual observation).
non_unique AS (
  SELECT DISTINCT a.addr
  FROM site_q a
  JOIN site_q b ON a.addr = b.addr AND a.dst_site < b.dst_site
  WHERE ST_DISTANCE(ST_GEOGPOINT(a.site_lon, a.site_lat), ST_GEOGPOINT(b.site_lon, b.site_lat)) / 1000
        > a.rtt_q10 * 100 + b.rtt_q10 * 100 + 100
),
refuted_addrs AS (
  -- the candidate step 04 would use is the lowest-ranked one present
  SELECT addr
  FROM cand_check
  WHERE addr NOT IN (SELECT addr FROM non_unique)
  GROUP BY addr
  HAVING ARRAY_AGG(refuted ORDER BY rank LIMIT 1)[OFFSET(0)]
),
nearest_site AS (
  SELECT addr,
    ARRAY_AGG(STRUCT(rtt_q10, site_lat, site_lon) ORDER BY rtt_q10, dst_site LIMIT 1)[OFFSET(0)] AS s
  FROM site_q
  WHERE addr IN (SELECT addr FROM refuted_addrs)
  GROUP BY addr
),
alternative AS (
  SELECT addr, ARRAY_AGG(STRUCT(source, lat, lon) ORDER BY rank LIMIT 1)[OFFSET(0)] AS a
  FROM cand_check
  WHERE NOT refuted AND addr IN (SELECT addr FROM refuted_addrs)
  GROUP BY addr
)
SELECT
  r.addr,
  CASE
    WHEN ns.s.rtt_q10 <= 1.5 THEN 'server_proximity'
    WHEN alt.addr IS NOT NULL THEN CONCAT('rtt_checked_', alt.a.source)
    ELSE 'refuted'
  END AS geo_source,
  CASE WHEN ns.s.rtt_q10 <= 1.5 THEN ns.s.site_lat ELSE alt.a.lat END AS lat,
  CASE WHEN ns.s.rtt_q10 <= 1.5 THEN ns.s.site_lon ELSE alt.a.lon END AS lon
FROM refuted_addrs r
JOIN nearest_site ns USING (addr)
LEFT JOIN alternative alt USING (addr);

-- ============================================================================
-- Main query: enrich hops + compute distances + produce final output
-- ============================================================================
-- Materialize into a temp table first so we can write both
-- events_with_as_and_geoloc AND giga_meter_measurements
-- from a single computation (avoids a ~3.4 TiB re-scan for the giga-meter filter).
CREATE TEMP TABLE _mapping_result AS

WITH
closest_metadata AS (
  SELECT * FROM _closest_as_metadata
),
closest_rdns_entry AS (
  SELECT * FROM _closest_rdns
),
closest_geo_entry AS (
  SELECT * FROM _closest_geo
),
extracted_prefixes AS (
  SELECT * FROM _extracted_prefixes
),

--------------------------------------------------------------------------------
-- Forward path: flatten hops, map to ASN/IXP, attach geo
--------------------------------------------------------------------------------

flattened_node_details AS (
  SELECT
    t.id,
    t.ip_version,
    t.dst_lat,
    t.dst_lon,
    t.src_lon,
    t.src_lat,
    t.dst_city,
    t.dst_country,
    s2s.dst_state,
    t.dst_asn,
    t.baseline_median_rtt AS baseline_rtt,
    node.ttl,
    node.addr,
    node.rdns_name,
    node.rtts
  FROM `${PROJECT}.${DS}.transient_events_union` t,
       UNNEST(t.node_details) AS node
  LEFT JOIN `hermes.site_to_state` s2s
    ON t.dst_site = s2s.dst_site
  WHERE t.partition_date = '${DAY}'
),

-- address -> ASN/IXP: resolved once for both directions in _addr_asn.
masked_ip_addresses AS (
  SELECT * FROM _addr_asn
),

node_with_prefix_matches AS (
  SELECT DISTINCT
    nd.id,
    nd.ip_version,
    nd.dst_lat,
    nd.dst_lon,
    nd.dst_asn,
    nd.src_lat,
    nd.src_lon,
    nd.dst_city,
    nd.dst_country,
    nd.dst_state,
    nd.baseline_rtt,
    nd.ttl,
    nd.addr,
    nd.rdns_name,
    nd.rtts,
    CASE
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 4 THEN (
        (NET.IP_NET_MASK(4, 8)  & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('10.0.0.0')
        OR (NET.IP_NET_MASK(4,12) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('172.16.0.0')
        OR (NET.IP_NET_MASK(4,16) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('192.168.0.0')
        OR (NET.IP_NET_MASK(4,10) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('100.64.0.0')
      )
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 16 THEN (
        (NET.IP_NET_MASK(16,10) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('fc00::')
        OR (NET.IP_NET_MASK(16,10) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('fe80::')
        OR (NET.IP_NET_MASK(16,96) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('::ffff:0:0')
        OR (NET.IP_NET_MASK(16,64) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('2001:db8::')
      )
      ELSE FALSE
    END AS is_private,
    CASE
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 4 AND NET.IP_NET_MASK(4, 8)  & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('10.0.0.0') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 4 AND NET.IP_NET_MASK(4, 12) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('172.16.0.0') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 4 AND NET.IP_NET_MASK(4, 16) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('192.168.0.0') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 4 AND NET.IP_NET_MASK(4, 10) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('100.64.0.0') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 16 AND NET.IP_NET_MASK(16,10) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('fc00::') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 16 AND NET.IP_NET_MASK(16,10) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('fe80::') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 16 AND NET.IP_NET_MASK(16,96) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('::ffff:0:0') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 16 AND NET.IP_NET_MASK(16,64) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('2001:db8::') THEN NULL
      ELSE mp.asn
    END AS associated_asn,
    mp.ixp AS associated_ixp,
    mp.ixp_partition_date
  FROM flattened_node_details nd
  LEFT JOIN masked_ip_addresses mp
    ON nd.addr = mp.ip
),

node_with_geo_info AS (
  SELECT DISTINCT
    nwp.id,
    nwp.ip_version,
    nwp.dst_lat,
    nwp.dst_lon,
    nwp.src_lon,
    nwp.src_lat,
    nwp.baseline_rtt,
    nwp.ttl,
    nwp.addr,
    nwp.rdns_name,
    nwp.rtts,
    nwp.associated_asn,
    nwp.associated_ixp,
    nwp.ixp_partition_date,
    -- lat/lon taken atomically from the SINGLE preferred source (HOIHO > IPInfo >
    -- RIPE), so the coordinate pair is coherent and the polygon metro below maps a
    -- real point — never a lat from one source mixed with a lon from another.
    CASE
      WHEN nwp.is_private THEN NULL
      WHEN nwp.ttl = 1 THEN nwp.dst_lat
      -- unannounced public space: may name different devices at different sites,
      -- so it is never geolocated (and never pooled across sites in 5b)
      WHEN nwp.associated_asn IS NULL THEN NULL
      WHEN hv.addr IS NOT NULL THEN hv.lat  -- 5b: database location refuted by RTT
      WHEN geo.lat IS NOT NULL AND geo.lon IS NOT NULL THEN geo.lat
      WHEN ip_geo.lat_ip_info IS NOT NULL AND ip_geo.lon_ip_info IS NOT NULL THEN ip_geo.lat_ip_info
      ELSE ip_geo.lat
    END AS latitude,
    CASE
      WHEN nwp.is_private THEN NULL
      WHEN nwp.ttl = 1 THEN nwp.dst_lon
      WHEN nwp.associated_asn IS NULL THEN NULL
      WHEN hv.addr IS NOT NULL THEN hv.lon
      WHEN geo.lat IS NOT NULL AND geo.lon IS NOT NULL THEN geo.lon
      WHEN ip_geo.lat_ip_info IS NOT NULL AND ip_geo.lon_ip_info IS NOT NULL THEN ip_geo.lon_ip_info
      ELSE ip_geo.lon
    END AS longitude,
    CASE
      WHEN nwp.is_private THEN NULL
      WHEN nwp.ttl = 1 THEN CONCAT(nwp.dst_city, '-', nwp.dst_state, '-', nwp.dst_country)
      -- replaced or removed locations: the metro polygon below names a replacement
      WHEN nwp.associated_asn IS NULL OR hv.addr IS NOT NULL THEN NULL
      -- Canonical naming: prefer the metro polygon (single authority across IPInfo/
      -- HOIHO/RIPE) so the same location groups identically regardless of source;
      -- fall back to per-source free-text only when no polygon matched.
      ELSE COALESCE(ip_geo.metro, geo.place, ip_geo.city_ip_info, ip_geo.city)
    END AS place,
    CASE WHEN nwp.is_private OR nwp.associated_asn IS NULL OR hv.addr IS NOT NULL THEN NULL
         ELSE geo.clli END AS clli,
    -- metro is the canonical `city-region-cc` geo field (full region name).
    -- Forward and reverse paths now derive it identically (COALESCE HOIHO + ipinfo),
    -- and the destination (ttl = 1) gets its metro from _dst_metro so it is no
    -- longer left NULL by the per-IP geoloc cache miss on M-Lab servers.
    CASE
      WHEN nwp.is_private THEN NULL
      WHEN nwp.ttl = 1 THEN dm.dst_metro
      WHEN nwp.associated_asn IS NULL OR hv.addr IS NOT NULL THEN NULL
      ELSE COALESCE(geo.metro, ip_geo.metro)
    END AS metro,
    CASE
      WHEN nwp.is_private THEN NULL
      WHEN nwp.ttl = 1 THEN nwp.dst_country
      WHEN nwp.associated_asn IS NULL OR hv.addr IS NOT NULL THEN NULL
      ELSE COALESCE(geo.cc, ip_geo.country_ip_info, ip_geo.country)
    END AS cc,
    CASE WHEN nwp.is_private THEN -1 ELSE COALESCE(ip_geo.score, -1) END AS score,
    -- Geo mapping provenance
    CASE
      WHEN nwp.is_private THEN NULL
      WHEN nwp.ttl = 1 THEN 'server_metadata'
      -- a hop that sent no reply has no address at all: it is not unannounced space
      WHEN nwp.addr IS NULL OR nwp.addr = '*' THEN NULL
      WHEN nwp.associated_asn IS NULL THEN 'unannounced'
      WHEN hv.addr IS NOT NULL THEN hv.geo_source
      WHEN geo.basis IS NOT NULL THEN geo.basis  -- hoiho_only / _agree / _facility / _operator_facility
      WHEN ip_geo.lat_ip_info IS NOT NULL THEN 'ipinfo'
      WHEN ip_geo.lat IS NOT NULL THEN 'ripe_ipmap'
      ELSE NULL
    END AS geo_source,
    CASE
      WHEN nwp.is_private OR nwp.ttl = 1 OR nwp.associated_asn IS NULL OR hv.addr IS NOT NULL THEN NULL
      WHEN geo.basis IS NOT NULL THEN NULL  -- HOIHO table has no partition_date
      ELSE ip_geo.partition_date
    END AS geo_partition_date
  FROM node_with_prefix_matches nwp
  -- admissible HOIHO row for this (address, hostname); see _hoiho_by_addr
  LEFT JOIN _hoiho_by_addr geo
    ON nwp.addr = geo.addr AND nwp.rdns_name = geo.rdns_name
  LEFT JOIN closest_geo_entry ip_geo
    ON nwp.addr = ip_geo.ip_address
  LEFT JOIN _dst_metro dm
    ON nwp.dst_lat = dm.dst_lat AND nwp.dst_lon = dm.dst_lon
  LEFT JOIN _hop_geo_validation hv
    ON nwp.addr = hv.addr
),

-- (forward hop-metro normalization + array reconstruction moved below, after the
--  reverse node-geo CTE, so both paths share ONE hop_coord_metro polygon lookup.)

--------------------------------------------------------------------------------
-- Reverse path: flatten hops, map to ASN/IXP, attach geo
--------------------------------------------------------------------------------

reverse_flattened_node_details AS (
  SELECT
    t.id,
    t.ip_version,
    t.src_lat,
    t.src_lon,
    t.dst_lat,
    t.dst_lon,
    t.baseline_median_rtt AS baseline_rtt,
    reverse_node.hop_ip AS addr,
    reverse_node.hop_number AS ttl,
    rdns.hostname AS rdns_name,
    -- revtr hop rtt is a separate ping from the M-Lab server to the hop (us);
    -- 0 means that ping got no reply, not a 0 ms RTT. Verified 2026-10-28 against
    -- revtr_raw.ping1: 20-42% of hops per type are 0 and none of those have a ping.
    NULLIF(reverse_node.rtt, 0) AS rtts,
    reverse_node.hop_type AS hop_type
  FROM `${PROJECT}.${DS}.transient_events_union` t,
       UNNEST(t.reverse_node_details) AS reverse_node
  LEFT JOIN closest_rdns_entry rdns
    ON rdns.ip_address = reverse_node.hop_ip
  WHERE t.partition_date = '${DAY}'
),

reverse_masked_ip_addresses AS (
  SELECT * FROM _addr_asn
),

reverse_node_with_prefix_matches AS (
  SELECT DISTINCT
    nd.id,
    nd.ip_version,
    nd.dst_lat,
    nd.dst_lon,
    nd.src_lat,
    nd.src_lon,
    nd.baseline_rtt,
    nd.ttl,
    nd.addr,
    nd.rdns_name,
    nd.rtts,
    CASE
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 4 THEN (
        (NET.IP_NET_MASK(4, 8)  & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('10.0.0.0')
        OR (NET.IP_NET_MASK(4,12) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('172.16.0.0')
        OR (NET.IP_NET_MASK(4,16) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('192.168.0.0')
        OR (NET.IP_NET_MASK(4,10) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('100.64.0.0')
      )
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 16 THEN (
        (NET.IP_NET_MASK(16,10) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('fc00::')
        OR (NET.IP_NET_MASK(16,10) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('fe80::')
        OR (NET.IP_NET_MASK(16,96) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('::ffff:0:0')
        OR (NET.IP_NET_MASK(16,64) & NET.SAFE_IP_FROM_STRING(nd.addr)) = NET.SAFE_IP_FROM_STRING('2001:db8::')
      )
      ELSE FALSE
    END AS is_private,
    CASE
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 4 AND NET.IP_NET_MASK(4, 8)  & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('10.0.0.0') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 4 AND NET.IP_NET_MASK(4, 12) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('172.16.0.0') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 4 AND NET.IP_NET_MASK(4, 16) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('192.168.0.0') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 4 AND NET.IP_NET_MASK(4, 10) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('100.64.0.0') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 16 AND NET.IP_NET_MASK(16,10) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('fc00::') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 16 AND NET.IP_NET_MASK(16,10) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('fe80::') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 16 AND NET.IP_NET_MASK(16,96) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('::ffff:0:0') THEN NULL
      WHEN BYTE_LENGTH(NET.SAFE_IP_FROM_STRING(nd.addr)) = 16 AND NET.IP_NET_MASK(16,64) & NET.SAFE_IP_FROM_STRING(nd.addr) = NET.SAFE_IP_FROM_STRING('2001:db8::') THEN NULL
      ELSE mp.asn
    END AS associated_asn,
    mp.ixp AS associated_ixp,
    mp.ixp_partition_date,
    nd.hop_type
  FROM reverse_flattened_node_details nd
  LEFT JOIN reverse_masked_ip_addresses mp
    ON nd.addr = mp.ip
),

reverse_node_with_geo_info AS (
  SELECT DISTINCT
    nwp.id,
    nwp.ip_version,
    nwp.dst_lat,
    nwp.dst_lon,
    nwp.src_lat,
    nwp.src_lon,
    nwp.baseline_rtt,
    nwp.ttl,
    nwp.addr,
    nwp.rdns_name,
    nwp.rtts,
    nwp.associated_asn,
    nwp.associated_ixp,
    nwp.ixp_partition_date,
    -- lat/lon taken atomically from the SINGLE preferred source (HOIHO > IPInfo > RIPE)
    CASE
      WHEN nwp.is_private THEN NULL
      WHEN nwp.associated_asn IS NULL THEN NULL  -- unannounced: never geolocated
      WHEN hv.addr IS NOT NULL THEN hv.lat      -- forward evidence refuted the database location
      WHEN geo.lat IS NOT NULL AND geo.lon IS NOT NULL THEN geo.lat
      WHEN ip_geo.lat_ip_info IS NOT NULL AND ip_geo.lon_ip_info IS NOT NULL THEN ip_geo.lat_ip_info
      ELSE ip_geo.lat
    END AS latitude,
    CASE
      WHEN nwp.is_private THEN NULL
      WHEN nwp.associated_asn IS NULL THEN NULL
      WHEN hv.addr IS NOT NULL THEN hv.lon
      WHEN geo.lat IS NOT NULL AND geo.lon IS NOT NULL THEN geo.lon
      WHEN ip_geo.lat_ip_info IS NOT NULL AND ip_geo.lon_ip_info IS NOT NULL THEN ip_geo.lon_ip_info
      ELSE ip_geo.lon
    END AS longitude,
    CASE WHEN nwp.is_private OR nwp.associated_asn IS NULL OR hv.addr IS NOT NULL THEN NULL
         ELSE COALESCE(ip_geo.metro, geo.place, ip_geo.city_ip_info, ip_geo.city) END AS place,
    CASE WHEN nwp.is_private OR nwp.associated_asn IS NULL OR hv.addr IS NOT NULL THEN NULL
         ELSE geo.clli END AS clli,
    CASE WHEN nwp.is_private OR nwp.associated_asn IS NULL OR hv.addr IS NOT NULL THEN NULL
         ELSE COALESCE(geo.metro, ip_geo.metro) END AS metro,
    CASE WHEN nwp.is_private OR nwp.associated_asn IS NULL OR hv.addr IS NOT NULL THEN NULL
         ELSE COALESCE(geo.cc, ip_geo.country_ip_info, ip_geo.country) END AS cc,
    CASE WHEN nwp.is_private THEN -1   ELSE COALESCE(ip_geo.score, -1) END AS score,
    -- Geo mapping provenance
    CASE
      WHEN nwp.is_private THEN NULL
      -- a hop that sent no reply has no address at all: it is not unannounced space
      WHEN nwp.addr IS NULL OR nwp.addr = '*' THEN NULL
      WHEN nwp.associated_asn IS NULL THEN 'unannounced'
      WHEN hv.addr IS NOT NULL THEN hv.geo_source
      WHEN geo.basis IS NOT NULL THEN geo.basis  -- hoiho_only / _agree / _facility / _operator_facility
      WHEN ip_geo.lat_ip_info IS NOT NULL THEN 'ipinfo'
      WHEN ip_geo.lat IS NOT NULL THEN 'ripe_ipmap'
      ELSE NULL
    END AS geo_source,
    CASE
      WHEN nwp.is_private OR nwp.associated_asn IS NULL OR hv.addr IS NOT NULL THEN NULL
      WHEN geo.basis IS NOT NULL THEN NULL  -- HOIHO table has no partition_date
      ELSE ip_geo.partition_date
    END AS geo_partition_date,
    nwp.hop_type
  FROM reverse_node_with_prefix_matches nwp
  -- admissible HOIHO row for this (address, hostname); see _hoiho_by_addr
  LEFT JOIN _hoiho_by_addr geo
    ON nwp.addr = geo.addr AND nwp.rdns_name = geo.rdns_name
  LEFT JOIN closest_geo_entry ip_geo
    ON nwp.addr = ip_geo.ip_address
  LEFT JOIN _hop_geo_validation hv
    ON nwp.addr = hv.addr
),

-- ── Single metro-polygon lookup, shared by BOTH forward and reverse hops ──────
-- Step 04 is the sole metro authority: map each hop's FINAL chosen (preferred-source)
-- lat/lon to a city-region-cc string via the metro polygon — the same NOT ST_CONTAINS
-- lookup as _src_metro / _dst_metro, but ONE definition covering every intermediate
-- hop on both paths AND the destination (ttl = 1). Independent of any precomputed
-- source `metro` column, so metro coverage == lat/lon coverage on every day.
hop_coords AS (
  SELECT DISTINCT lat, lon
  FROM (
    SELECT latitude AS lat, longitude AS lon FROM node_with_geo_info
    UNION ALL
    SELECT latitude AS lat, longitude AS lon FROM reverse_node_with_geo_info
  )
  WHERE lat IS NOT NULL AND lon IS NOT NULL
),
-- Single pass, same shape as _dst_metro; see its header for why this is one CTE
-- and one join rather than covered/nearby/join. This statement already carries
-- ~67 CTEs, and the three-CTE form tipped the script past BigQuery's query
-- planning limit.
hop_coord_metro AS (
  SELECT
    c.lat,
    c.lon,
    ARRAY_AGG(mp.metro ORDER BY
      ST_COVERS(mp.polygon, ST_GEOGPOINT(c.lon, c.lat)) DESC,
      ST_DISTANCE(ST_GEOGPOINT(c.lon, c.lat),
                  ST_GEOGPOINT(mp.seed_lon, mp.seed_lat)),
      mp.metro_id
      LIMIT 1)[SAFE_OFFSET(0)] AS metro
  FROM hop_coords c
  JOIN `${METRO_POLYGONS}` mp
    ON ST_DWITHIN(mp.polygon, ST_GEOGPOINT(c.lon, c.lat), 100000)
  GROUP BY 1, 2
),

-- Per-observation guard: 5b validates addresses with >= 3 traceroutes from a site.
-- An observation whose own RTT still cannot reach its location (too little evidence
-- to judge the address) loses the location for that observation only, instead of
-- the whole measurement being discarded downstream.
node_with_geo_info_normalized AS (
  SELECT
    n.* EXCEPT(metro, place, latitude, longitude, geo_source, loc_refuted),
    IF(n.loc_refuted, NULL, n.latitude) AS latitude,
    IF(n.loc_refuted, NULL, n.longitude) AS longitude,
    IF(n.loc_refuted, 'refuted_observation', n.geo_source) AS geo_source,
    IF(n.loc_refuted, NULL, COALESCE(cm.metro, n.metro)) AS metro,  -- polygon authority (also covers dst ttl=1); NULL coords stay NULL
    IF(n.loc_refuted, NULL, COALESCE(cm.metro, n.place)) AS place    -- place := polygon metro (coord-canonical); was raw source string
  FROM (
    SELECT
      n0.*,
      COALESCE(
        n0.ttl > 1 AND n0.rtts > 0
        AND n0.rtts * 100 < ST_DISTANCE(ST_GEOGPOINT(n0.longitude, n0.latitude),
                                        ST_GEOGPOINT(n0.dst_lon, n0.dst_lat)) / 1000 - 100,
        FALSE
      ) AS loc_refuted
    FROM node_with_geo_info n0
  ) n
  LEFT JOIN hop_coord_metro cm
    ON n.latitude = cm.lat AND n.longitude = cm.lon
),

-- Reconstruct forward node_details array
reconstructed_node_details AS (
  SELECT
    id, ip_version, dst_lat, dst_lon, src_lat, src_lon,
    AVG(baseline_rtt) AS baseline_rtt,
    ARRAY_AGG(
      STRUCT(ttl, addr, rdns_name, rtts, associated_asn, associated_ixp,
             latitude, longitude, place, clli, metro, cc, score,
             geo_source, geo_partition_date, ixp_partition_date)
      ORDER BY ttl
    ) AS updated_node_details
  FROM node_with_geo_info_normalized
  GROUP BY id, ip_version, dst_lat, dst_lon, src_lat, src_lon
),

reverse_node_with_geo_info_normalized AS (
  SELECT
    n.* EXCEPT(metro, place),
    COALESCE(cm.metro, n.metro) AS metro,
    COALESCE(cm.metro, n.place) AS place    -- place := polygon metro (coord-canonical); was raw source string
  FROM reverse_node_with_geo_info n
  LEFT JOIN hop_coord_metro cm
    ON n.latitude = cm.lat AND n.longitude = cm.lon
),

--------------------------------------------------------------------------------
-- Reverse-path loop cleanup (AS + metro) — per M-Lab RevTr guidance.
-- RevTr stitches RR/atlas segments; hop_type=4 ("intersected record-route atlas")
-- hops have an ambiguous position and can manufacture spurious AS/geographic
-- loops. Rule (matches M-Lab docs): (1) drop hop_type=4 hops that create an
-- A-[4:B]-A excursion in AS or metro (keep the rest); (2) truncate at any genuine
-- re-entry (a hop whose AS/metro reappears after leaving it), keeping the
-- reliable dst-side prefix. Loop detection uses HERMES-derived associated_asn +
-- metro, compared against the nearest NON-NULL neighbor so unmapped/infra hops
-- (NULL asn) don't fake an excursion. Truncation keeps ttl < reentry_ttl.
-- VERIFIED 2026-10-12 (2026-10-01, 10% of reverse paths): low ttl is the CLIENT
-- end -- the first mapped hop is in the client's AS for 99.7% of paths -- i.e. the
-- revTr destination, where the measurement starts, so truncation keeps that end
-- and drops the server side. Cost of it: of the ~18% of paths the raw-loop flag
-- marks, the published path ends in the server's AS 53.7% of the time vs 93.8%
-- for unflagged paths, so roughly 8% of all reverse paths lose their server-side
-- hops (the interconnect next to the M-Lab site) to truncation.
--------------------------------------------------------------------------------
reverse_hops_neighbors AS (
  SELECT n.*,
    LAST_VALUE(associated_asn IGNORE NULLS)  OVER w_prev AS prev_asn_nn,
    FIRST_VALUE(associated_asn IGNORE NULLS) OVER w_next AS next_asn_nn,
    LAST_VALUE(metro IGNORE NULLS)  OVER w_prev AS prev_metro_nn,
    FIRST_VALUE(metro IGNORE NULLS) OVER w_next AS next_metro_nn
  FROM reverse_node_with_geo_info_normalized n
  WINDOW
    w_prev AS (PARTITION BY id ORDER BY ttl ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
    w_next AS (PARTITION BY id ORDER BY ttl ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)
),
-- (1) remove hop_type=4 A-[4:B]-A excursions in AS or metro
reverse_hops_drop4 AS (
  SELECT * EXCEPT(prev_asn_nn, next_asn_nn, prev_metro_nn, next_metro_nn)
  FROM reverse_hops_neighbors
  WHERE NOT (
    hop_type = 4 AND (
      (associated_asn IS NOT NULL AND prev_asn_nn = next_asn_nn AND associated_asn != prev_asn_nn)
      OR (metro IS NOT NULL AND prev_metro_nn = next_metro_nn AND metro != prev_metro_nn)
    )
  )
),
-- (2) detect the first genuine AS re-entry among surviving hops.
--     NB: truncation fires on AS re-entry ONLY. Metro/city re-entry is deliberately
--     NOT a truncation trigger — a real-data test (2026-07-01) showed metro-only
--     re-entry hits ~35% of paths and is dominated by geoloc noise (a backbone
--     router geolocated to a neighbouring metro and back), not real routing loops.
--     Metro loops caused by hop_type=4 are still removed by step (1) above.
reverse_hops_scan AS (
  SELECT *,
    LAST_VALUE(associated_asn IGNORE NULLS)
      OVER (PARTITION BY id ORDER BY ttl ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS pv_asn,
    MIN(IF(associated_asn IS NOT NULL, ttl, NULL)) OVER (PARTITION BY id, associated_asn) AS first_ttl_asn
  FROM reverse_hops_drop4
),
reverse_hops_truncpt AS (
  SELECT id,
    MIN(CASE
      WHEN associated_asn IS NOT NULL AND associated_asn != pv_asn AND first_ttl_asn < ttl
      THEN ttl END) AS reentry_ttl
  FROM reverse_hops_scan
  GROUP BY id
),
reverse_hops_clean AS (
  SELECT s.* EXCEPT(pv_asn, first_ttl_asn)
  FROM reverse_hops_scan s
  LEFT JOIN reverse_hops_truncpt t USING (id)
  WHERE t.reentry_ttl IS NULL OR s.ttl < t.reentry_ttl
),

-- Reconstruct reverse node_details array (keep hop_type, convert rtts to seconds)
reverse_reconstructed_node_details_without_flag AS (
  SELECT
    id, ip_version, dst_lat, dst_lon, src_lat, src_lon,
    AVG(baseline_rtt) AS baseline_rtt,
    ARRAY_AGG(
      STRUCT(ttl, addr, rdns_name, rtts / 1000 AS rtts,
             associated_asn, associated_ixp,
             latitude, longitude, place, clli, metro, cc, score,
             geo_source, geo_partition_date, ixp_partition_date,
             hop_type)
      ORDER BY ttl
    ) AS updated_node_details
  FROM reverse_hops_clean
  GROUP BY id, ip_version, dst_lat, dst_lon, src_lat, src_lon
),

--------------------------------------------------------------------------------
-- Reverse path: distance / RTT checks
--------------------------------------------------------------------------------

reverse_valid_coords AS (
  SELECT
    id, ip_version, dst_lat, dst_lon, src_lat, src_lon, baseline_rtt,
    n.ttl, n.addr, n.rdns_name, n.rtts,
    n.associated_asn, n.associated_ixp,
    n.latitude, n.longitude, n.place, n.clli, n.metro, n.cc, n.score,
    n.geo_source, n.geo_partition_date, n.ixp_partition_date,
    n.hop_type
  FROM reverse_reconstructed_node_details_without_flag,
       UNNEST(updated_node_details) AS n
),

reverse_filled_coords AS (
  SELECT *,
    LAST_VALUE(latitude IGNORE NULLS)
      OVER (PARTITION BY id ORDER BY ttl DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS filled_latitude,
    LAST_VALUE(longitude IGNORE NULLS)
      OVER (PARTITION BY id ORDER BY ttl DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS filled_longitude
  FROM reverse_valid_coords
),

reverse_distances AS (
  SELECT *,
    LAG(filled_latitude)  OVER (PARTITION BY id ORDER BY ttl DESC) AS prev_latitude,
    LAG(filled_longitude) OVER (PARTITION BY id ORDER BY ttl DESC) AS prev_longitude,
    CASE
      WHEN LAG(filled_latitude) OVER (PARTITION BY id ORDER BY ttl DESC) IS NOT NULL
        AND LAG(filled_longitude) OVER (PARTITION BY id ORDER BY ttl DESC) IS NOT NULL
        AND filled_latitude IS NOT NULL AND filled_longitude IS NOT NULL
      THEN ST_DISTANCE(
        ST_GEOGPOINT(filled_longitude, filled_latitude),
        ST_GEOGPOINT(
          LAG(filled_longitude) OVER (PARTITION BY id ORDER BY ttl DESC),
          LAG(filled_latitude) OVER (PARTITION BY id ORDER BY ttl DESC)
        )
      ) / 1000
      ELSE 0
    END AS hop_distance_km
  FROM reverse_filled_coords
),

reverse_cumulative_calculations AS (
  SELECT *,
    SUM(hop_distance_km)
      OVER (PARTITION BY id ORDER BY ttl DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
      AS cumulative_distance_km
  FROM reverse_distances
),

reverse_distance_rtt_checks AS (
  SELECT
    id, ip_version, ttl, addr, rdns_name, rtts,
    associated_asn, associated_ixp,
    latitude, longitude, place, clli, metro, cc, score,
    geo_source, geo_partition_date, ixp_partition_date,
    cumulative_distance_km, hop_type,
    CASE
      WHEN latitude IS NULL OR longitude IS NULL OR dst_lat IS NULL OR dst_lon IS NULL THEN NULL
      ELSE ST_DISTANCE(ST_GEOGPOINT(longitude, latitude), ST_GEOGPOINT(dst_lon, dst_lat)) / 1000
    END AS distance_to_destination_km,
    CASE
      WHEN cumulative_distance_km IS NULL OR latitude IS NULL OR longitude IS NULL OR dst_lat IS NULL OR dst_lon IS NULL THEN NULL
      ELSE (cumulative_distance_km / 200)
        + (ST_DISTANCE(ST_GEOGPOINT(longitude, latitude), ST_GEOGPOINT(dst_lon, dst_lat)) / (200 * 1000))
    END AS speed_of_internet_fiber,
    -- No RTT of its own (scamper1 keeps no TTL-1 reply, so usually the first router)
    -- means the check cannot run: NULL, like a hop without a location, not 'Below threshold'.
    CASE
      WHEN cumulative_distance_km IS NULL OR latitude IS NULL OR longitude IS NULL OR dst_lat IS NULL OR dst_lon IS NULL THEN NULL
      WHEN rtts IS NULL THEN NULL
      WHEN (
        (cumulative_distance_km / 200)
        + ST_DISTANCE(ST_GEOGPOINT(longitude, latitude), ST_GEOGPOINT(dst_lon, dst_lat)) / (200 * 1000)
      ) > rtts THEN 'Above threshold'
      ELSE 'Below threshold'
    END AS distance_rtt_check,
    CASE
      WHEN rtts IS NULL THEN 'Not responsive'
      WHEN rtts > baseline_rtt THEN 'Above baseline'
      ELSE 'Within baseline'
    END AS above_baseline_flag,
    CASE
      WHEN rtts IS NULL THEN 'Not responsive'
      WHEN rtts + 3 > LAG(rtts) OVER (PARTITION BY id ORDER BY ttl) THEN 'Increasing'
      ELSE 'Stable/Decreasing'
    END AS increasing_latency_flag
  FROM reverse_cumulative_calculations
),

reverse_distance_rtt_checks_with_metas_info AS (
  SELECT
    id, ip_version, ttl, addr, rdns_name, rtts,
    rd.associated_asn, associated_ixp,
    rd.latitude, rd.longitude, place, clli, metro, cc, score,
    geo_source, geo_partition_date, ixp_partition_date,
    cumulative_distance_km, distance_to_destination_km,
    speed_of_internet_fiber, distance_rtt_check,
    above_baseline_flag, increasing_latency_flag,
    CASE
      WHEN COUNT(CASE WHEN above_baseline_flag = 'Within baseline' THEN 1 END)
        OVER (PARTITION BY id ORDER BY ttl ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) > 0
      THEN 'False'
      WHEN COUNT(CASE WHEN increasing_latency_flag = 'Stable/Decreasing' THEN 1 END)
        OVER (PARTITION BY id ORDER BY ttl ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) > 0
      THEN 'False'
      ELSE 'True'
    END AS baseline_consistency_flag,
    hop_type,
    as_metadata.organization.OrgName AS associated_org,
    as_metadata.PeeringDB_name AS associated_peeringdb_name,
    -- facilities_info DISABLED (storage cost); proximity logic preserved in corrections/facility_proximity.sql
    ARRAY<STRUCT<facility_name STRING, facility_city STRING, distance_km FLOAT64>>[] AS facilities_info
  FROM reverse_distance_rtt_checks rd
  LEFT JOIN closest_metadata as_metadata
    ON CAST(as_metadata.asn AS INT64) = CAST(rd.associated_asn AS INT64)
  GROUP BY
    id, ip_version, ttl, addr, rdns_name, rtts, rd.associated_asn, associated_ixp,
    rd.latitude, rd.longitude, place, clli, metro, cc, score,
    geo_source, geo_partition_date, ixp_partition_date,
    cumulative_distance_km, distance_to_destination_km,
    speed_of_internet_fiber, distance_rtt_check,
    above_baseline_flag, increasing_latency_flag,
    hop_type, as_metadata.organization.OrgName, as_metadata.PeeringDB_name
),

with_speed_of_light_reverse_node_details AS (
  SELECT
    id, ip_version,
    ARRAY_AGG(
      STRUCT(
        ttl, addr, rdns_name, rtts,
        associated_asn, associated_ixp, associated_org, associated_peeringdb_name,
        latitude, longitude, place, clli, cc, score, metro,
        geo_source, geo_partition_date, ixp_partition_date,
        hop_type,
        facilities_info,
        cumulative_distance_km, distance_to_destination_km,
        speed_of_internet_fiber, distance_rtt_check,
        above_baseline_flag, increasing_latency_flag
      )
      ORDER BY ttl
    ) AS updated_node_details
  FROM reverse_distance_rtt_checks_with_metas_info
  GROUP BY id, ip_version
),

--------------------------------------------------------------------------------
-- Reverse path: interdomain symmetry + fishy type-4 flags
--------------------------------------------------------------------------------

-- Identify hops with hop_type IN (11, 12, 2) where ASN/org changes
interdomain_symmetry AS (
  SELECT
    id,
    ttl,
    TRUE AS is_interdomain_symmetry
  FROM (
    SELECT
      id,
      node.ttl,
      node.hop_type,
      node.associated_asn,
      node.associated_org,
      (
        SELECT hop.associated_asn
        FROM UNNEST(updated_node_details) AS hop
        WHERE hop.ttl < node.ttl AND hop.associated_asn IS NOT NULL
        ORDER BY hop.ttl DESC
        LIMIT 1
      ) AS prev_asn,
      (
        SELECT hop.associated_asn
        FROM UNNEST(updated_node_details) AS hop
        WHERE hop.ttl > node.ttl AND hop.associated_asn IS NOT NULL
        ORDER BY hop.ttl ASC
        LIMIT 1
      ) AS next_asn,
      (
        SELECT hop.associated_org
        FROM UNNEST(updated_node_details) AS hop
        WHERE hop.ttl < node.ttl AND hop.associated_org IS NOT NULL
        ORDER BY hop.ttl DESC
        LIMIT 1
      ) AS prev_org,
      (
        SELECT hop.associated_org
        FROM UNNEST(updated_node_details) AS hop
        WHERE hop.ttl > node.ttl AND hop.associated_org IS NOT NULL
        ORDER BY hop.ttl ASC
        LIMIT 1
      ) AS next_org
    FROM
      with_speed_of_light_reverse_node_details,
      UNNEST(updated_node_details) AS node
    WHERE node.hop_type IN (11, 12, 2)
  )
  WHERE (
    (prev_asn IS NOT NULL AND prev_asn != associated_asn) OR
    (prev_org IS NOT NULL AND prev_org != associated_org)
  )
),

-- RTTs of the last node with hop_type != 4
last_non_type_4 AS (
  SELECT
    id,
    MAX(IF(node.hop_type != 4, node.rtts, NULL)) AS last_rtts
  FROM
    with_speed_of_light_reverse_node_details,
    UNNEST(updated_node_details) AS node
  GROUP BY id
),

-- Identify type-4 hops with suspiciously high RTT jump (> 50 ms)
fishy_type_4 AS (
  SELECT
    n.id,
    node.ttl,
    TRUE AS is_fishy_type_4
  FROM
    with_speed_of_light_reverse_node_details n,
    UNNEST(updated_node_details) AS node
  LEFT JOIN last_non_type_4 l
    ON n.id = l.id
  WHERE
    node.hop_type = 4
    AND (node.rtts - l.last_rtts) > 50
),

-- Combine reverse node details with interdomain_symmetry and fishy_type_4 flags
reverse_reconstructed_node_details AS (
  SELECT
    wsld.id,
    wsld.ip_version,
    ARRAY_AGG(
      STRUCT(
        node.ttl, node.addr, node.rdns_name, node.rtts,
        node.associated_asn, node.associated_ixp,
        node.associated_org, node.associated_peeringdb_name,
        node.latitude, node.longitude, node.place, node.clli, node.cc, node.score, node.metro,
        node.geo_source, node.geo_partition_date, node.ixp_partition_date,
        node.hop_type, node.facilities_info,
        node.cumulative_distance_km, node.distance_to_destination_km,
        node.speed_of_internet_fiber, node.distance_rtt_check,
        node.above_baseline_flag, node.increasing_latency_flag,
        COALESCE(isd.is_interdomain_symmetry, FALSE) AS is_interdomain_symmetry,
        COALESCE(ft4.is_fishy_type_4, FALSE) AS is_fishy_type_4
      )
      ORDER BY node.ttl
    ) AS updated_node_details
  FROM with_speed_of_light_reverse_node_details wsld,
       UNNEST(wsld.updated_node_details) AS node
  LEFT JOIN interdomain_symmetry isd
    ON wsld.id = isd.id AND node.ttl = isd.ttl
  LEFT JOIN fishy_type_4 ft4
    ON wsld.id = ft4.id AND node.ttl = ft4.ttl
  GROUP BY wsld.id, wsld.ip_version
),

--------------------------------------------------------------------------------
-- Forward path: distance / RTT checks
--------------------------------------------------------------------------------

valid_coords AS (
  SELECT
    id, ip_version, dst_lat, dst_lon, src_lat, src_lon, baseline_rtt,
    n.ttl, n.addr, n.rdns_name, n.rtts,
    n.associated_asn, n.associated_ixp,
    n.latitude, n.longitude, n.place, n.clli, n.metro, n.cc, n.score,
    n.geo_source, n.geo_partition_date, n.ixp_partition_date
  FROM reconstructed_node_details,
       UNNEST(updated_node_details) AS n
),

filled_coords AS (
  SELECT *,
    LAST_VALUE(latitude IGNORE NULLS)
      OVER (PARTITION BY id ORDER BY ttl ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS filled_latitude,
    LAST_VALUE(longitude IGNORE NULLS)
      OVER (PARTITION BY id ORDER BY ttl ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS filled_longitude
  FROM valid_coords
),

distances AS (
  SELECT *,
    LAG(filled_latitude)  OVER (PARTITION BY id ORDER BY ttl) AS prev_latitude,
    LAG(filled_longitude) OVER (PARTITION BY id ORDER BY ttl) AS prev_longitude,
    CASE
      WHEN LAG(filled_latitude) OVER (PARTITION BY id ORDER BY ttl) IS NOT NULL
        AND LAG(filled_longitude) OVER (PARTITION BY id ORDER BY ttl) IS NOT NULL
        AND latitude IS NOT NULL AND longitude IS NOT NULL
      THEN ST_DISTANCE(
        ST_GEOGPOINT(filled_longitude, filled_latitude),
        ST_GEOGPOINT(
          LAG(filled_longitude) OVER (PARTITION BY id ORDER BY ttl),
          LAG(filled_latitude) OVER (PARTITION BY id ORDER BY ttl)
        )
      ) / 1000
      ELSE 0
    END AS hop_distance_km
  FROM filled_coords
),

cumulative_calculations AS (
  SELECT *,
    SUM(hop_distance_km)
      OVER (PARTITION BY id ORDER BY ttl ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
      AS cumulative_distance_km
  FROM distances
),

distance_rtt_checks AS (
  SELECT
    id, ip_version, ttl, addr, rdns_name, rtts,
    associated_asn, associated_ixp,
    latitude, longitude, place, clli, metro, cc, score,
    geo_source, geo_partition_date, ixp_partition_date,
    dst_lat, dst_lon, src_lat, src_lon, baseline_rtt,
    cumulative_distance_km,
    CASE
      WHEN latitude IS NULL OR longitude IS NULL OR src_lat IS NULL OR src_lon IS NULL THEN NULL
      ELSE ST_DISTANCE(ST_GEOGPOINT(longitude, latitude), ST_GEOGPOINT(src_lon, src_lat)) / 1000
    END AS distance_to_destination_km,
    -- Scamper measures server -> client: cumulative_distance_km is the traced
    -- server-to-hop leg, while the geodesic hop-to-server leg closes a conservative
    -- RTT lower bound. This intentionally uses dst (server), unlike the remaining
    -- distance above, which uses src (client).
    CASE
      WHEN cumulative_distance_km IS NULL OR latitude IS NULL OR longitude IS NULL OR dst_lat IS NULL OR dst_lon IS NULL THEN NULL
      ELSE (cumulative_distance_km / 200)
        + (ST_DISTANCE(ST_GEOGPOINT(longitude, latitude), ST_GEOGPOINT(dst_lon, dst_lat)) / (200 * 1000))
    END AS speed_of_internet_fiber,
    -- Per-hop bound (same test as 5b): depends only on this hop's own location, so a
    -- mislocated earlier hop no longer fails every later one. speed_of_internet_fiber
    -- above keeps the old path-cumulative value for reference. No RTT of its own
    -- (scamper1 keeps no TTL-1 reply, so usually the first router) means the check
    -- cannot run: NULL, not 'Below threshold'.
    CASE
      WHEN latitude IS NULL OR longitude IS NULL OR dst_lat IS NULL OR dst_lon IS NULL THEN NULL
      WHEN rtts IS NULL THEN NULL
      WHEN rtts * 100
        < ST_DISTANCE(ST_GEOGPOINT(longitude, latitude), ST_GEOGPOINT(dst_lon, dst_lat)) / 1000 - 100
        THEN 'Above threshold'
      ELSE 'Below threshold'
    END AS distance_rtt_check,
    CASE
      WHEN rtts IS NULL THEN 'Not responsive'
      WHEN rtts > baseline_rtt THEN 'Above baseline'
      ELSE 'Within baseline'
    END AS above_baseline_flag,
    CASE
      WHEN rtts IS NULL THEN 'Not responsive'
      WHEN rtts + 3 > LAG(rtts) OVER (PARTITION BY id ORDER BY ttl) THEN 'Increasing'
      ELSE 'Stable/Decreasing'
    END AS increasing_latency_flag
  FROM cumulative_calculations
),

distance_rtt_checks_with_metas_info AS (
  SELECT
    id, ip_version, ttl, addr, rdns_name, rtts,
    rd.associated_asn, associated_ixp,
    rd.latitude, rd.longitude, place, clli, metro, cc, score,
    geo_source, geo_partition_date, ixp_partition_date,
    dst_lat, dst_lon, src_lat, src_lon,
    cumulative_distance_km, distance_to_destination_km,
    speed_of_internet_fiber, distance_rtt_check,
    above_baseline_flag, increasing_latency_flag,
    CASE
      WHEN EXISTS (
        SELECT 1
        FROM distance_rtt_checks
        WHERE above_baseline_flag = 'Within baseline' AND id = rd.id
      ) THEN 'False'
      WHEN EXISTS (
        SELECT 1
        FROM distance_rtt_checks
        WHERE increasing_latency_flag = 'Stable/Decreasing' AND id = rd.id
      ) THEN 'False'
      ELSE 'True'
    END AS baseline_consistency_flag,
    as_metadata.organization.OrgName AS associated_org,
    as_metadata.PeeringDB_name AS associated_peeringdb_name,
    -- facilities_info DISABLED (storage cost); proximity logic preserved in corrections/facility_proximity.sql
    ARRAY<STRUCT<facility_name STRING, facility_city STRING, distance_km FLOAT64>>[] AS facilities_info
  FROM distance_rtt_checks rd
  LEFT JOIN closest_metadata as_metadata
    ON CAST(as_metadata.asn AS INT64) = CAST(rd.associated_asn AS INT64)
  GROUP BY
    id, ip_version, ttl, addr, rdns_name, rtts, rd.associated_asn, associated_ixp,
    rd.latitude, rd.longitude, place, clli, metro, cc, score,
    geo_source, geo_partition_date, ixp_partition_date,
    dst_lat, dst_lon, src_lat, src_lon,
    cumulative_distance_km, distance_to_destination_km,
    speed_of_internet_fiber, distance_rtt_check,
    above_baseline_flag, increasing_latency_flag,
    as_metadata.organization.OrgName, as_metadata.PeeringDB_name
),

forward_reconstructed_node_details_with_latency AS (
  SELECT
    id, ip_version,
    AVG(dst_lat) AS dst_lat,
    AVG(dst_lon) AS dst_lon,
    AVG(src_lat) AS src_lat,
    AVG(src_lon) AS src_lon,
    ARRAY_AGG(
      STRUCT(
        ttl, addr, rdns_name, rtts,
        associated_asn, associated_org, associated_peeringdb_name,
        associated_ixp,
        latitude, longitude, place, clli, cc, metro, score,
        geo_source, geo_partition_date, ixp_partition_date,
        facilities_info,
        cumulative_distance_km, distance_to_destination_km,
        speed_of_internet_fiber, distance_rtt_check,
        above_baseline_flag, increasing_latency_flag,
        baseline_consistency_flag
      )
      ORDER BY ttl
    ) AS updated_node_details
  FROM distance_rtt_checks_with_metas_info
  GROUP BY id, ip_version
),

--------------------------------------------------------------------------------
-- Path distances
--------------------------------------------------------------------------------

reverse_path_distances AS (
  SELECT
    rrd.id,
    rrd.ip_version,
    (
      SELECT node.cumulative_distance_km
      FROM UNNEST(rrd.updated_node_details) AS node
      ORDER BY node.ttl
      LIMIT 1
    ) AS total_gcd_distance
  FROM reverse_reconstructed_node_details rrd
),

forward_path_distances AS (
  SELECT
    rrd.id,
    rrd.ip_version,
    (
      SELECT
        node.cumulative_distance_km +
          ST_DISTANCE(
            ST_GEOGPOINT(
              LAST_VALUE(node.longitude IGNORE NULLS)
                OVER (ORDER BY node.ttl ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),
              LAST_VALUE(node.latitude IGNORE NULLS)
                OVER (ORDER BY node.ttl ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)),
            ST_GEOGPOINT(rrd.src_lon, rrd.src_lat))
          / 1000
      FROM UNNEST(rrd.updated_node_details) AS node
      ORDER BY node.ttl DESC
      LIMIT 1
    ) AS total_gcd_distance
  FROM forward_reconstructed_node_details_with_latency rrd
),

--------------------------------------------------------------------------------
-- Final join: attach enriched forward + reverse arrays to events
--------------------------------------------------------------------------------

final_results AS (
  SELECT
    t.* EXCEPT (node_details, reverse_node_details, partition_date),
    f.updated_node_details AS forward_updated_node_details,
    COALESCE(
      fpd.total_gcd_distance,
      ST_DISTANCE(
        ST_GEOGPOINT(t.src_lon, t.src_lat),
        ST_GEOGPOINT(t.dst_lon, t.dst_lat))
        / 1000) AS forward_distance,
    COALESCE(
      rpd.total_gcd_distance,
      ST_DISTANCE(
        ST_GEOGPOINT(t.src_lon, t.src_lat),
        ST_GEOGPOINT(t.dst_lon, t.dst_lat))
        / 1000) AS reverse_distance,
    COALESCE(
      fpd.total_gcd_distance,
      ST_DISTANCE(
        ST_GEOGPOINT(t.src_lon, t.src_lat),
        ST_GEOGPOINT(t.dst_lon, t.dst_lat))
        / 1000)
      + COALESCE(
        rpd.total_gcd_distance,
        ST_DISTANCE(
          ST_GEOGPOINT(t.src_lon, t.src_lat),
          ST_GEOGPOINT(t.dst_lon, t.dst_lat))
          / 1000) AS both_way_distance,
    r.updated_node_details AS reverse_updated_node_details,
    CASE
      WHEN t.id LIKE '%virtual%' THEN TRUE
      ELSE FALSE
    END AS is_virtual,
    EXISTS(
      SELECT 1
      FROM UNNEST(f.updated_node_details) AS ud
      WHERE CAST(ud.associated_asn AS INT64) = CAST(t.src_asn AS INT64)
    ) AS is_reaching_dst_asn,
    CAST('${DAY}' AS DATE) AS partition_date
  FROM `${PROJECT}.${DS}.transient_events_union` t
  LEFT JOIN forward_reconstructed_node_details_with_latency f
    ON t.id = f.id AND t.ip_version = f.ip_version
  LEFT JOIN reverse_reconstructed_node_details r
    ON t.id = r.id AND t.ip_version = r.ip_version
  LEFT JOIN forward_path_distances fpd
    ON t.id = fpd.id AND t.ip_version = fpd.ip_version
  LEFT JOIN reverse_path_distances rpd
    ON t.id = rpd.id AND t.ip_version = rpd.ip_version
  WHERE t.partition_date = '${DAY}'
),

--------------------------------------------------------------------------------
-- AS loop detection (forward + reverse)
--------------------------------------------------------------------------------

forward_as_loop_detection AS (
  SELECT
    id,
    forward_asn_path,
    ARRAY_LENGTH(forward_asn_path) AS forward_asn_count,
    ARRAY_LENGTH(
      ARRAY(
        SELECT DISTINCT asn
        FROM UNNEST(forward_asn_path) AS asn
        WHERE asn IS NOT NULL AND asn != -1
      )
    ) AS distinct_valid_forward_asn_count,
    ARRAY_LENGTH(
      ARRAY(
        SELECT asn
        FROM UNNEST(forward_asn_path) AS asn
        WHERE asn IS NULL OR asn = -1
      )
    ) AS null_or_negative_one_count,
    -- One definition shared with the events_enriched view. Over the mapped
    -- hops (ASN not -1) in TTL order:
    --   forward_unresponse_within_AS: an AS reappears after hops with no ASN
    --     (A ... A), silent or replied-but-unmapped;
    --   forward_loop: an AS reappears after a DIFFERENT AS (A B A), with
    --     consecutive same-AS hops collapsed first.
    -- The previous logic (inherited from legacy `loop_induced_by_*`) flagged any
    -- unmapped hop as the first, and any fully mapped path that stayed in one
    -- AS for two hops as the second.
    COALESCE((
      SELECT LOGICAL_OR(asn = prev_asn AND o - prev_o > 1)
      FROM (
        SELECT asn, o, LAG(asn) OVER (ORDER BY o) AS prev_asn, LAG(o) OVER (ORDER BY o) AS prev_o
        FROM UNNEST(forward_asn_path) AS asn WITH OFFSET o
        WHERE asn != -1
      )
    ), FALSE) AS forward_unresponse_within_AS,
    (
      SELECT COUNT(*) > COUNT(DISTINCT asn)
      FROM (
        SELECT asn, LAG(asn) OVER (ORDER BY o) AS prev_asn
        FROM UNNEST(forward_asn_path) AS asn WITH OFFSET o
        WHERE asn != -1
      )
      WHERE prev_asn IS NULL OR asn != prev_asn
    ) AS forward_loop
  FROM (
    SELECT
      id,
      ARRAY_AGG(
        IF(associated_asn IS NULL, -1, associated_asn) ORDER BY ttl
      ) AS forward_asn_path
    FROM node_with_geo_info
    GROUP BY id
  )
),

reverse_as_loop_detection AS (
  SELECT
    id,
    reverse_asn_path,
    ARRAY_LENGTH(reverse_asn_path) AS reverse_asn_count,
    ARRAY_LENGTH(
      ARRAY(
        SELECT DISTINCT asn
        FROM UNNEST(reverse_asn_path) AS asn
        WHERE asn IS NOT NULL AND asn != -1
      )
    ) AS distinct_valid_reverse_asn_count,
    ARRAY_LENGTH(
      ARRAY(
        SELECT asn
        FROM UNNEST(reverse_asn_path) AS asn
        WHERE asn IS NULL OR asn = -1
      )
    ) AS null_or_negative_one_count,
    -- One definition shared with the events_enriched view. Over the mapped
    -- hops (ASN not -1) in TTL order:
    --   reverse_unresponsive_within_AS: an AS reappears after hops with no ASN
    --     (A ... A), silent or replied-but-unmapped;
    --   reverse_loop: an AS reappears after a DIFFERENT AS (A B A), with
    --     consecutive same-AS hops collapsed first.
    -- The previous logic (inherited from legacy `loop_induced_by_*`) flagged any
    -- unmapped hop as the first, and any fully mapped path that stayed in one
    -- AS for two hops as the second.
    COALESCE((
      SELECT LOGICAL_OR(asn = prev_asn AND o - prev_o > 1)
      FROM (
        SELECT asn, o, LAG(asn) OVER (ORDER BY o) AS prev_asn, LAG(o) OVER (ORDER BY o) AS prev_o
        FROM UNNEST(reverse_asn_path) AS asn WITH OFFSET o
        WHERE asn != -1
      )
    ), FALSE) AS reverse_unresponsive_within_AS,
    (
      SELECT COUNT(*) > COUNT(DISTINCT asn)
      FROM (
        SELECT asn, LAG(asn) OVER (ORDER BY o) AS prev_asn
        FROM UNNEST(reverse_asn_path) AS asn WITH OFFSET o
        WHERE asn != -1
      )
      WHERE prev_asn IS NULL OR asn != prev_asn
    ) AS reverse_loop
  FROM (
    SELECT
      id,
      ARRAY_AGG(
        IF(associated_asn IS NULL, -1, associated_asn) ORDER BY ttl
      ) AS reverse_asn_path
    FROM reverse_node_with_geo_info
    GROUP BY id
  )
)

-- Final results with loop detection flags
SELECT
  fr.*,
  ral.reverse_unresponsive_within_AS,
  fal.forward_unresponse_within_AS,
  fal.forward_loop,
  ral.reverse_loop
FROM final_results fr
LEFT JOIN forward_as_loop_detection fal
  ON fr.id = fal.id
LEFT JOIN reverse_as_loop_detection ral
  ON fr.id = ral.id;

-- ============================================================================
-- Annotate the SRC node with its metro polygon (same canonical naming as the hops).
-- Inverted polygons => NOT(ST_CONTAINS) = "inside".
--
-- This used to OVERWRITE src_city with the metro, so every stage after this point
-- silently re-grouped at a coarser granularity than 02 tested at: 22.78% of keys
-- covered several tested populations, 06 built hyperedge pair strings on the
-- collapsed label, and 07's >=10 day-of gate counted whole metros. src_city now
-- keeps the detection label and the metro is an annotation.
-- See docs/proposals/2026-08-group-granularity.md.
-- ============================================================================
-- Positive geometry via ST_COVERS against ${METRO_POLYGONS}; see the _dst_metro
-- header for why no country constraint is needed. Measured on this exact
-- coordinate set for 2026-08-08 (29,698,426 rows / 60,142 distinct coordinates),
-- against the old inverted lookup this replaces:
--   unassigned          36  ->  0
--   ambiguous       49,641  ->  0
--   cross-country  184,105  ->  0
--   metro region agreeing with MaxMind's own src_state: 62.83% -> 78.60%
CREATE TEMP TABLE _src_metro AS
WITH src_coords AS (
  SELECT DISTINCT src_lat AS lat, src_lon AS lon
  FROM _mapping_result
  WHERE src_lat IS NOT NULL AND src_lon IS NOT NULL
    AND COALESCE(detection_granularity, 'city') != 'metro'
)
-- Single pass; see the _dst_metro header. Measured on this exact coordinate set
-- for 2026-08-08 (29,698,426 rows / 60,142 distinct coordinates) against the old
-- inverted lookup: unassigned 36 -> 0, ambiguous 49,641 -> 0, cross-country
-- 184,105 -> 0, and metro region agreement with MaxMind's own src_state
-- 62.83% -> 78.60%. 924 of those coordinates (1.5%) sit offshore of the boundary
-- coastline and reach their cell through the 100 km tolerance.
SELECT
  u.lat,
  u.lon,
  ARRAY_AGG(mp.metro ORDER BY
    ST_COVERS(mp.polygon, ST_GEOGPOINT(u.lon, u.lat)) DESC,
    ST_DISTANCE(ST_GEOGPOINT(u.lon, u.lat),
                ST_GEOGPOINT(mp.seed_lon, mp.seed_lat)),
    mp.metro_id
    LIMIT 1)[SAFE_OFFSET(0)] AS metro,
  ARRAY_AGG(mp.state_resolved ORDER BY
    ST_COVERS(mp.polygon, ST_GEOGPOINT(u.lon, u.lat)) DESC,
    ST_DISTANCE(ST_GEOGPOINT(u.lon, u.lat),
                ST_GEOGPOINT(mp.seed_lon, mp.seed_lat)),
    mp.metro_id
    LIMIT 1)[SAFE_OFFSET(0)] AS metro_state
FROM src_coords u
JOIN `${METRO_POLYGONS}` mp
  ON ST_DWITHIN(mp.polygon, ST_GEOGPOINT(u.lon, u.lat), 100000)
GROUP BY 1, 2;

CREATE OR REPLACE TEMP TABLE _mapping_result AS
SELECT
  m.* REPLACE (
    -- Readable label: client city NAME + the metro's FULL state name + country
    -- (Castello de la Plana-VC-ES -> Castello de la Plana-Comunidad Valenciana-ES).
    -- Parsed from the RIGHT: subdivision ISO codes never contain '-', but city and
    -- state names do (Saint-Agapit-QC-CA, Ile-de-France).
    -- NOTE: this is a LABEL, not the grouping key. Substituting the metro's state
    -- merges 45 of 30,222 labels (0.15%) where a city's polygon sits in another
    -- state (Kansas City-KS/MO, Chester-NY). src_group_label keeps the exact key
    -- 02 grouped on, and every count is computed against that.
    IF(
      m.detection_granularity = 'metro',
      m.src_group_label,
      IF(sm.metro_state IS NULL, m.src_city,
         CONCAT(
           ARRAY_TO_STRING(ARRAY(
             SELECT p FROM UNNEST(SPLIT(m.src_city, '-')) p WITH OFFSET o
             WHERE o <= ARRAY_LENGTH(SPLIT(m.src_city, '-')) - 3 ORDER BY o), '-'),
           '-', sm.metro_state,
           '-', ARRAY_REVERSE(SPLIT(m.src_city, '-'))[SAFE_OFFSET(0)]
         ))
    ) AS src_city,
    -- Keep src_state on the same authority as the label above, so the row does
    -- not carry the full name in src_city and a different region vocabulary in
    -- src_state.
    -- 07 passes src_state through untouched, so this is what reaches the
    -- public table.
    IF(m.detection_granularity = 'metro', m.src_state,
       COALESCE(sm.metro_state, m.src_state)) AS src_state
  ),
  -- In metro mode the authoritative metro came from the raw-measurement
  -- resolver before aggregation. Never re-resolve it from the group centroid.
  IF(m.detection_granularity = 'metro', m.src_group_label,
     COALESCE(sm.metro, m.src_city)) AS src_metro
FROM _mapping_result m
LEFT JOIN _src_metro sm ON m.src_lat = sm.lat AND m.src_lon = sm.lon;

-- ============================================================================
-- Write to both output tables from the temp table (no re-scan), atomically.
-- Explicit column names so INSERT is immune to column ordering differences.
-- ============================================================================
BEGIN TRANSACTION;

INSERT INTO `${PROJECT}.${DS}.events_with_as_and_geoloc`
  (id, dst, src, ndt_rtt, ndt_throughput, ndt_loss_rate, traceroute_rtt,
   total_windows, is_consistent, src_city, src_lat, src_state, src_lon,
   dst_lat, dst_lon, src_asn, dst_site, dst_city, dst_asn, dst_country,
   src_country, src_asn_name, client_name, start, window_start, reach_dest,
   number_of_measurements_baseline, number_of_unique_src_ips_baseline,
   unique_ip_count_per_site, measurement_count_per_site,
   baseline_median_rtt, baseline_median_throughput,
   baseline_median_upload_throughput, baseline_median_loss, ip_version,
   revtr_system_label, revtr_stop_reason, revtr_fail_reason,
   is_try_from_destination_AS, revtr_id,
   city_median_rtt, city_ninetyth_percentile_rtt,
   city_oneth_percentile_rtt, city_tenth_percentile_rtt,
   city_median_throughput, city_ninetyth_percentile_throughput,
   forward_updated_node_details, forward_distance, reverse_distance,
   both_way_distance, reverse_updated_node_details,
   is_virtual, is_reaching_dst_asn, partition_date,
   reverse_unresponsive_within_AS, forward_unresponse_within_AS,
   forward_loop, reverse_loop,
   anomaly_ratio_rtt, anomaly_rtt_count,
   anomaly_ratio_throughput, anomaly_throughput_count,
   anomaly_ratio_upload_throughput, anomaly_upload_throughput_count,
   anomaly_loss_ratio,
   difference_latency, difference_throughput, difference_upload_throughput,
   median_upload_throughput,
   wasserstein_throughput_result, wasserstein_upload_throughput_result,
   mann_whitney_latency, mann_whitney_throughput, mann_whitney_upload_throughput,
   t_test_latency,
   -- Detection identity (from 02) + geo annotations (set here)
   detection_granularity, src_group_label, src_metro, client_geo_source)
SELECT
  id, dst, src, ndt_rtt, ndt_throughput, ndt_loss_rate, traceroute_rtt,
  total_windows, is_consistent, src_city, src_lat, src_state, src_lon,
  dst_lat, dst_lon, src_asn, dst_site, dst_city, dst_asn, dst_country,
  src_country, src_asn_name, client_name, start, window_start, reach_dest,
  number_of_measurements_baseline, number_of_unique_src_ips_baseline,
  unique_ip_count_per_site, measurement_count_per_site,
  baseline_median_rtt, baseline_median_throughput,
  baseline_median_upload_throughput, baseline_median_loss, ip_version,
  revtr_system_label, revtr_stop_reason, revtr_fail_reason,
  is_try_from_destination_AS, revtr_id,
  city_median_rtt, city_ninetyth_percentile_rtt,
  city_oneth_percentile_rtt, city_tenth_percentile_rtt,
  city_median_throughput, city_ninetyth_percentile_throughput,
  forward_updated_node_details, forward_distance, reverse_distance,
  both_way_distance, reverse_updated_node_details,
  is_virtual, is_reaching_dst_asn, partition_date,
  reverse_unresponsive_within_AS, forward_unresponse_within_AS,
  forward_loop, reverse_loop,
  anomaly_ratio_rtt, anomaly_rtt_count,
  anomaly_ratio_throughput, anomaly_throughput_count,
  anomaly_ratio_upload_throughput, anomaly_upload_throughput_count,
  anomaly_loss_ratio,
  difference_latency, difference_throughput, difference_upload_throughput,
  median_upload_throughput,
  wasserstein_throughput_result, wasserstein_upload_throughput_result,
  mann_whitney_latency, mann_whitney_throughput, mann_whitney_upload_throughput,
  t_test_latency,
  detection_granularity, src_group_label, src_metro, client_geo_source
FROM _mapping_result;

INSERT INTO `${PROJECT}.${DS}.giga_meter_measurements`
  (id, dst, src, ndt_rtt, ndt_throughput, ndt_loss_rate, traceroute_rtt,
   total_windows, is_consistent, src_city, src_lat, src_state, src_lon,
   dst_lat, dst_lon, src_asn, dst_site, dst_city, dst_asn, dst_country,
   src_country, src_asn_name, client_name, start, window_start, reach_dest,
   number_of_measurements_baseline, number_of_unique_src_ips_baseline,
   unique_ip_count_per_site, measurement_count_per_site,
   baseline_median_rtt, baseline_median_throughput,
   baseline_median_upload_throughput, baseline_median_loss, ip_version,
   revtr_system_label, revtr_stop_reason, revtr_fail_reason,
   is_try_from_destination_AS, revtr_id,
   city_median_rtt, city_ninetyth_percentile_rtt,
   city_oneth_percentile_rtt, city_tenth_percentile_rtt,
   city_median_throughput, city_ninetyth_percentile_throughput,
   forward_updated_node_details, forward_distance, reverse_distance,
   both_way_distance, reverse_updated_node_details,
   is_virtual, is_reaching_dst_asn, partition_date,
   reverse_unresponsive_within_AS, forward_unresponse_within_AS,
   forward_loop, reverse_loop,
   anomaly_ratio_rtt, anomaly_rtt_count,
   anomaly_ratio_throughput, anomaly_throughput_count,
   anomaly_ratio_upload_throughput, anomaly_upload_throughput_count,
   anomaly_loss_ratio,
   difference_latency, difference_throughput, difference_upload_throughput,
   median_upload_throughput,
   wasserstein_throughput_result, wasserstein_upload_throughput_result,
   mann_whitney_latency, mann_whitney_throughput, mann_whitney_upload_throughput,
   t_test_latency,
   -- Detection identity (from 02) + geo annotations (set here)
   detection_granularity, src_group_label, src_metro, client_geo_source)
SELECT
  id, dst, src, ndt_rtt, ndt_throughput, ndt_loss_rate, traceroute_rtt,
  total_windows, is_consistent, src_city, src_lat, src_state, src_lon,
  dst_lat, dst_lon, src_asn, dst_site, dst_city, dst_asn, dst_country,
  src_country, src_asn_name, client_name, start, window_start, reach_dest,
  number_of_measurements_baseline, number_of_unique_src_ips_baseline,
  unique_ip_count_per_site, measurement_count_per_site,
  baseline_median_rtt, baseline_median_throughput,
  baseline_median_upload_throughput, baseline_median_loss, ip_version,
  revtr_system_label, revtr_stop_reason, revtr_fail_reason,
  is_try_from_destination_AS, revtr_id,
  city_median_rtt, city_ninetyth_percentile_rtt,
  city_oneth_percentile_rtt, city_tenth_percentile_rtt,
  city_median_throughput, city_ninetyth_percentile_throughput,
  forward_updated_node_details, forward_distance, reverse_distance,
  both_way_distance, reverse_updated_node_details,
  is_virtual, is_reaching_dst_asn, partition_date,
  reverse_unresponsive_within_AS, forward_unresponse_within_AS,
  forward_loop, reverse_loop,
  anomaly_ratio_rtt, anomaly_rtt_count,
  anomaly_ratio_throughput, anomaly_throughput_count,
  anomaly_ratio_upload_throughput, anomaly_upload_throughput_count,
  anomaly_loss_ratio,
  difference_latency, difference_throughput, difference_upload_throughput,
  median_upload_throughput,
  wasserstein_throughput_result, wasserstein_upload_throughput_result,
  mann_whitney_latency, mann_whitney_throughput, mann_whitney_upload_throughput,
  t_test_latency,
  detection_granularity, src_group_label, src_metro, client_geo_source
FROM _mapping_result
WHERE (
        client_name = 'giga-meter'
     -- A school IP listed for ANY month the trace window (DAY-8..DAY) touches: on
     -- 3 October this partition still holds late-September traces, and
     -- September's list is what identifies them. Same rule as the production
     -- correction (scripts/correct_giga_client_name.py, window_list), so a date
     -- this step rewrites keeps the rows that correction kept.
     OR src IN (
          SELECT ip_address
          FROM `${PROJECT}.${DS}.giga_school_ips`
          WHERE month_start BETWEEN DATE_TRUNC(DATE_SUB(CAST('${DAY}' AS DATE), INTERVAL 8 DAY), MONTH)
                                AND DATE_TRUNC(CAST('${DAY}' AS DATE), MONTH)
            AND ip_address IS NOT NULL
        )
      )
  -- Write each measurement exactly ONCE, without ever dropping one.
  --
  -- partition_date here is the HERMES *analysis* date, not the measurement's.
  -- Step 03 pulls scamper traces over a 7-day lookback
  -- (s.date BETWEEN ${ONE_WEEK_EARLIER} AND ${DAY}) and attaches them to that
  -- day's groups, so one trace is written once per analysis date that pulls it
  -- in — ~8x duplication on (id, src_asn, src_group_label, dst_site).
  --
  -- DO NOT dedup with "DATE(window_start) = ${DAY}". It looks equivalent and is
  -- not: a trace only gets an offset-0 row if its group also appears in
  -- anomaly_counts_union on the trace's OWN day. Groups present every day
  -- always do; intermittent groups often never do, so the rule silently deletes
  -- them entirely. Measured 2026-08-05 on events_with_as_and_geoloc, cohort
  -- window_start = 2026-06-10:
  --   IN 24560 / Bangalore   present 8/8 days  ->   0.0% lost
  --   TH 24378 / Nonthaburi  present 1/8 days  -> 100.0% lost
  --   ID 4761  / Bekasi      present 6/8 days  -> 100.0% lost
  --   giga-meter cohort overall             -> 24.6% lost
  -- The bias runs precisely against the sparse/bursty groups this pipeline
  -- exists to find.
  --
  -- (ANY_VALUE(window_start) in 03 was considered as a second cause and ruled
  -- out: the grain there is (id, src, dst, ip_version) and the rows collapsed
  -- are hops of one trace, so window_start is constant within the group.
  -- Measured over 2026-06-10..06-17: 0 of 58,608 multi-partition keys had more
  -- than one distinct window_start.)
  --
  -- Instead: first-writer-wins. Whichever analysis date reaches a measurement
  -- first writes it; later dates skip it. Same one-row-per-key guarantee, no
  -- dependence on any particular offset existing, so nothing is ever lost.
  --
  -- The NOT EXISTS is bounded to the last 8 partitions: a prior copy can only
  -- have been written by an analysis date within the 7-day lookback, so this
  -- prunes to 8 partitions instead of scanning the table.
  --
  -- NOTE the parentheses above: the giga selector is an OR, so this AND must
  -- wrap it or it would bind to the src IN branch alone and silently drop every
  -- client_name = 'giga-meter' row.
  AND NOT EXISTS (
        SELECT 1
        FROM `${PROJECT}.${DS}.giga_meter_measurements` g
        WHERE g.partition_date BETWEEN DATE_SUB(DATE('${DAY}'), INTERVAL 7 DAY)
                                   AND DATE('${DAY}')
          -- One trace = (id, src_asn, dst_site). src_group_label is NOT part of
          -- the identity: the same trace can carry a different label on another
          -- analysis date (NULL when its group is absent from that day's
          -- anomaly_counts_union, or another metro when the client's closest
          -- geolocation row changes), and keying on it wrote a second copy --
          -- 9,996 of 478,956 traces (2.0%) in October 2026, 8,873 of them via a
          -- label change. Within one analysis date the key is already unique
          -- (03 drops ids shared by several tests).
          AND g.id       = _mapping_result.id
          AND g.src_asn  = _mapping_result.src_asn
          AND g.dst_site = _mapping_result.dst_site
      );

-- Both output tables or neither: the resume guard looks only at
-- events_with_as_and_geoloc, so a failure between the two INSERTs used to leave a
-- date "done" without its GIGA rows. An error rolls the transaction back.
COMMIT TRANSACTION;
