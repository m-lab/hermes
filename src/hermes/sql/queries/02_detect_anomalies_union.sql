--------------------------------------------------------------------------------
-- @requires-udf: wasserstein_permutation_test
-- @requires-udf: welch_from_moments
-- HERMES (union): anomaly detection only (no topology joins)
--
-- Input:  `mlab-collaboration.${DS}.merged_download_upload`
-- Output: `mlab-collaboration.${DS}.anomaly_counts_union`
-- Partition: partition_date = 2026-04-08
--
-- Processes IPv4 and IPv6 independently via ip_version partitioning.
-- DETECTION_GRANULARITY is validated by the runner and asserted here. Metro
-- mode resolves the canonical source group before trimming or statistics, so
-- it pools raw observations rather than relabelling city-level test results.
--------------------------------------------------------------------------------
-- CREATE OR REPLACE TABLE `mlab-collaboration.${DS}.anomaly_counts_union`
-- PARTITION BY partition_date
-- AS
-- Bounded statistics. The JS UDFs below used to receive every test in a group: a
-- 7-day baseline of 170k-270k values for the largest groups (AS29465/los02,
-- AS55836/del02), which exhausted BigQuery's JS UDF memory and failed the WHOLE
-- date (12 backfill dates dropped). Mann-Whitney and Welch now run in SQL on the
-- FULL data (MannWhitneyResults / WelchResults: rank sums and moments), so they
-- are exact at any group size. Only the Wasserstein permutation test still runs
-- on arrays in JS; it gets at most stats_cap() values per side, a deterministic
-- simple random sample, because every array below is aggregated in
-- FARM_FINGERPRINT(test id) order and capped() keeps a prefix. Medians, anomaly
-- ratios, sample-count gates and loss fractions still read the full arrays. The
-- cap binds for ~0.05% of groups (~100-165/day).
CREATE TEMP FUNCTION stats_cap() AS (20000);
-- Wasserstein permutations, p = (c+1)/(B+1). The permutation p-value is a Monte Carlo
-- estimate; groups near p = 0.05 flip with the seed. Measured on 2026-10-09: at B = 199
-- re-seeding flipped 18% of download flags (472/2572); B = 999 roughly halves that
-- (1/sqrt(B)) at ~18 min for this step instead of ~7. Bytes billed do not depend on B.
CREATE TEMP FUNCTION w1_permutations() AS (999);
CREATE TEMP FUNCTION capped(a ARRAY<FLOAT64>) AS (
  ARRAY(SELECT x FROM UNNEST(a) AS x WITH OFFSET o WHERE o < stats_cap() ORDER BY o)
);
-- Normal CDF via the Abramowitz-Stegun 7.1.26 erf, the same polynomial the old
-- mann_whitney_u UDF used, so p-values match it to floating-point precision.
-- IEEE_DIVIDE keeps JS semantics (Inf/NaN) where the UDF divided by zero.
CREATE TEMP FUNCTION erf_as(x FLOAT64) AS (
  IF(x >= 0, 1, -1) * (1 - (((((1.061405429 * IEEE_DIVIDE(1, 1 + 0.3275911 * ABS(x))
    - 1.453152027) * IEEE_DIVIDE(1, 1 + 0.3275911 * ABS(x)) + 1.421413741)
    * IEEE_DIVIDE(1, 1 + 0.3275911 * ABS(x)) - 0.284496736)
    * IEEE_DIVIDE(1, 1 + 0.3275911 * ABS(x)) + 0.254829592)
    * IEEE_DIVIDE(1, 1 + 0.3275911 * ABS(x)) * EXP(-x * x)))
);
CREATE TEMP FUNCTION normal_cdf_as(x FLOAT64) AS ((1 + erf_as(x / SQRT(2))) / 2);
-- Per-group, per-metric RNG seed for the permutation test, independent of the data.
CREATE TEMP FUNCTION w1_seed(asn INT64, city STRING, site STRING, ipv STRING, metric STRING) AS (
  FARM_FINGERPRINT(CONCAT(IFNULL(CAST(asn AS STRING), ''), '|', IFNULL(city, ''), '|',
    IFNULL(site, ''), '|', IFNULL(ipv, ''), '|${DAY}|', metric)) & 0xFFFFFFFF
);

ASSERT '${DETECTION_GRANULARITY}' IN ('city', 'metro')
  AS 'DETECTION_GRANULARITY must be city or metro';

-- _source_metro_lookup is gone: Phase A0 already resolved every client IP
-- to a metro in unified_src_ip_to_geoloc, so detection no longer does a spatial
-- join at all. That also removes the ST_COVERS/ST_DWITHIN work from this step.


INSERT INTO `mlab-collaboration.${DS}.anomaly_counts_union`
  (src_asn, src_country, src_asn_name, src_city, src_lat, src_lon, src_state,
   dst_lat, dst_lon, dst_site, dst_city, dst_asn, dst_country, ip_version,
   baseline_median_rtt, baseline_median_throughput,
   baseline_median_upload_throughput, baseline_median_loss, baseline_p95_loss,
   baseline_lossy_fraction, baseline_lossy_count, is_consistent,
   unique_ip_count_per_site, measurement_count_per_site,
   number_of_measurements_baseline, number_of_unique_src_ips_baseline,
   total_group_rows, anomaly_ratio_throughput,
   anomaly_ratio_upload_throughput, anomaly_ratio_rtt, anomaly_loss_ratio,
   difference_latency, difference_throughput, difference_upload_throughput,
   wasserstein_throughput_result, wasserstein_upload_throughput_result,
   mann_whitney_latency, mann_whitney_throughput,
   mann_whitney_upload_throughput, z_loss_occurrence,
   mann_whitney_loss_severity, t_test_latency, client_name,
   anomaly_rtt_count, anomaly_throughput_count,
   anomaly_upload_throughput_count, anomaly_loss_rate_count, partition_date,
   detection_granularity, src_group_label, client_geo_source)

WITH
MeasurementsWithGroup AS (
  -- Client geography comes from IPInfo (unified_src_ip_to_geoloc, written by
  -- Phase A0), NOT MaxMind. Rewriting the client.Geo struct in place means every
  -- downstream reference keeps working unchanged, and none of them can
  -- accidentally still be reading MaxMind.
  --
  -- Why replace rather than blend: MaxMind emits a single designated point per
  -- country when it cannot place a client below country level -- 547,105
  -- measurements on 864 coordinates across 185 countries on 2026-08-07, sometimes
  -- the geographic centre (India 21.997,79.001), often the capital (Tokyo, London,
  -- Paris, Jakarta). Metro grouping piled those into whichever metro contains the
  -- point, leaving Tokyo 53.3% and Paris 55.9% synthetic. IPInfo resolves them
  -- properly: 8,066 distinct cities at a median /24.5.
  --
  -- Where IPInfo has nothing the geography is NULL, deliberately. Coverage is
  -- 99.995% of client IPs / 99.05% of measurements (measured against the 2-month
  -- stale BigQuery snapshot, so a lower bound on the daily MMDB). A NULL city
  -- yields a NULL group label, which is exactly how MaxMind's unplaceable clients
  -- already behaved -- excluded rather than guessed at.
  --
  -- NOTE: Subdivision1ISOCode now carries IPInfo's full region NAME, not an ISO
  -- code, so city-mode labels become `Paris-Ile-de-France-FR` rather than
  -- `Paris-IDF-FR`. That matches the metro label shape.
  SELECT
    ndt.* REPLACE (
      (SELECT AS STRUCT ndt.client.* REPLACE (
          (SELECT AS STRUCT ndt.client.Geo.* REPLACE (
              g.city_ip_info        AS City,
              g.region_ip_info      AS Subdivision1ISOCode,
              g.country_ip_info     AS CountryCode,
              g.lat_ip_info         AS Latitude,
              g.lon_ip_info         AS Longitude
          )) AS Geo
      )) AS client
    ),
    IF(
      '${DETECTION_GRANULARITY}' = 'metro',
      g.metro,
      CONCAT(g.city_ip_info, '-', g.region_ip_info, '-', g.country_ip_info)
    ) AS detection_src_city,
    -- The client's region either way: in metro mode the metro was resolved from
    -- this same coordinate, so IPInfo's region is the consistent answer and
    -- avoids re-parsing it out of the metro string.
    g.region_ip_info AS detection_src_state
  FROM `mlab-collaboration.${DS}.merged_download_upload` ndt
  LEFT JOIN (
    -- One row per IP: the geolocation closest in time to the day being detected,
    -- mirroring _closest_geo in 04.
    SELECT * EXCEPT(rn) FROM (
      SELECT ip_address, city_ip_info, region_ip_info, country_ip_info,
             lat_ip_info, lon_ip_info, metro,
             -- Match on the IPInfo dump that produced the row, NOT on partition_date.
             -- partition_date is the RUN's target date, so a batched run stamps every
             -- IP in its lookback with one value: 3,592,678 rows landed on 2025-07-31
             -- carrying traffic from 07-11 onward. Ordering by that picks rows by how
             -- the runs happened to be batched. The dump date is a property of the
             -- geolocation itself. COALESCE covers rows written before the column
             -- existed, where partition_date is a fair proxy because a nightly used
             -- that day's dump.
             ROW_NUMBER() OVER (
               PARTITION BY ip_address
               ORDER BY ABS(DATE_DIFF(COALESCE(geoloc_snapshot_date, partition_date),
                                      DATE '${DAY}', DAY)) ASC,
                        COALESCE(geoloc_snapshot_date, partition_date) DESC,
                        COALESCE(city_ip_info, '') ASC,
                        COALESCE(region_ip_info, '') ASC,
                        COALESCE(country_ip_info, '') ASC,
                        COALESCE(lat_ip_info, -999.0) ASC,
                        COALESCE(lon_ip_info, -999.0) ASC,
                        COALESCE(metro, '') ASC
             ) AS rn
      -- BOTH address families. The enrichment writes IPv4 and IPv6 client
      -- geolocation to separate tables (the enricher is instantiated once per
      -- family, each with its own `tables` dict), so reading only the IPv4 table
      -- silently drops every IPv6 client: 1,169,928 of 2,564,893 distinct client
      -- IPs on 2026-08-07 (45.6%), carrying 1,786,805 of 4,855,404 measurements
      -- (36.8%). Those measurements got a NULL group label and left detection
      -- entirely -- which is why the first staging run showed transient events
      -- down 70% rather than the expected small change.
      --
      -- UNION ALL, not a join: an address belongs to exactly one family, so the
      -- two tables are disjoint on ip_address and the ROW_NUMBER below still
      -- yields one row per IP.
      FROM (
        SELECT ip_address, partition_date, geoloc_snapshot_date, city_ip_info,
               region_ip_info, country_ip_info, lat_ip_info, lon_ip_info, metro
        FROM `mlab-collaboration.hermes.unified_src_ip_to_geoloc`
        UNION ALL
        SELECT ip_address, partition_date, geoloc_snapshot_date, city_ip_info,
               region_ip_info, country_ip_info, lat_ip_info, lon_ip_info, metro
        FROM `mlab-collaboration.hermes.unified_src_ip_to_geoloc_ipv6`
      )
    ) WHERE rn = 1
  ) g
    ON ndt.client_ip = g.ip_address
  WHERE ndt.partition_date BETWEEN '${ONE_WEEK_EARLIER}' AND '${DAY}'
    -- An unresolved coordinate is not a metro. Do not silently mix a city
    -- fallback into a partition labelled as metro-derived.
    AND ('${DETECTION_GRANULARITY}' != 'metro' OR g.metro IS NOT NULL)
),
--------------------------------------------------------------------------------
-- A) Find consistent IP addresses (distance + "metro_rank"), then keep them.
--------------------------------------------------------------------------------
All_Client_Locations AS (
  SELECT DISTINCT
    CONCAT(client.Geo.City, '-', client.Geo.Subdivision1ISOCode, '-', client.Geo.CountryCode) AS client_city,
    client.Geo.Latitude  AS client_lat,
    client.Geo.Longitude AS client_lon,
    ip_version
  FROM MeasurementsWithGroup
  WHERE
    partition_date BETWEEN '${ONE_WEEK_EARLIER}' AND '${DAY}'
    AND client.Geo.Latitude IS NOT NULL
    AND client.Geo.Longitude IS NOT NULL
),

All_Server_Locations AS (
  SELECT DISTINCT
    server.Geo.City        AS server_city,
    server.Geo.Latitude    AS server_lat,
    server.Geo.Longitude   AS server_lon,
    ip_version
  FROM MeasurementsWithGroup
  WHERE
    partition_date BETWEEN '${ONE_WEEK_EARLIER}' AND '${DAY}'
    AND server.Geo.Latitude IS NOT NULL
    AND server.Geo.Longitude IS NOT NULL
    AND server.Geo.City IS NOT NULL
),

MinDistancesPerCity AS (
  SELECT
    c.client_city,
    c.ip_version,
    MIN(
      ST_DISTANCE(
        ST_GEOGPOINT(c.client_lon, c.client_lat),
        ST_GEOGPOINT(s.server_lon, s.server_lat)
      ) / 1000
    ) AS min_gcd_km
  FROM All_Client_Locations c
  CROSS JOIN All_Server_Locations s
  WHERE c.ip_version = s.ip_version
  GROUP BY c.client_city, c.ip_version
),

DistanceCalc AS (
  SELECT
    CONCAT(client.Geo.City, '-', client.Geo.Subdivision1ISOCode, '-', client.Geo.CountryCode) AS client_city,
    client_ip,
    ip_version,
    ST_DISTANCE(
      ST_GEOGPOINT(client.Geo.Longitude, client.Geo.Latitude),
      ST_GEOGPOINT(server.Geo.Longitude, server.Geo.Latitude)
    ) / 1000 AS gcd_km,
    metro_rank,
    client_name AS client_type
  FROM MeasurementsWithGroup
  WHERE
    partition_date BETWEEN '${ONE_WEEK_EARLIER}' AND '${DAY}'
),

FilteredIPs AS (
  SELECT
    d.client_ip,
    d.ip_version,
    md.min_gcd_km
  FROM DistanceCalc d
  JOIN MinDistancesPerCity md
    ON d.client_city = md.client_city
    AND d.ip_version = md.ip_version
  WHERE
    (
      ABS(d.gcd_km - md.min_gcd_km) < 25
      AND d.metro_rank IN ('0', '1', '2', '3')
    )
    OR (d.client_type != 'ist')
),

ConsistentIPs AS (
  SELECT DISTINCT client_ip, ip_version
  FROM FilteredIPs
),

--------------------------------------------------------------------------------
-- B) For the consistent IPs, limit each group to 40% of measurements.
--------------------------------------------------------------------------------
ConsistentSRCCounts AS (
  SELECT
    ndt.client_ip,
    ndt.ip_version,
    COUNT(*) AS cnt
  FROM MeasurementsWithGroup ndt
  JOIN ConsistentIPs cip
    ON ndt.client_ip = cip.client_ip
   AND ndt.ip_version = cip.ip_version
  WHERE
    ndt.partition_date BETWEEN '${ONE_WEEK_EARLIER}' AND '${DAY}'
  GROUP BY ndt.client_ip, ndt.ip_version
),

AllMeasurementsForTrimming AS (
  SELECT
    client.Network.ASNumber AS src_asn,
    ndt.detection_src_city AS src_city,
    client.Geo.CountryCode AS src_country,
    server.Site AS dst_site,
    ndt.client_ip,
    ndt.ip_version,
    id AS measurement_id
  FROM MeasurementsWithGroup ndt
  JOIN ConsistentSRCCounts csc
    ON ndt.client_ip = csc.client_ip
    AND ndt.ip_version = csc.ip_version
  WHERE
    ndt.partition_date >= '${ONE_WEEK_EARLIER}' AND ndt.partition_date < '${DAY}'
),

Enumerated AS (
  SELECT
    am.*,
    COUNT(*) OVER (PARTITION BY src_asn, src_city, dst_site, ip_version) AS group_total_measurements,
    ROW_NUMBER() OVER (
      PARTITION BY src_asn, src_city, dst_site, client_ip, ip_version
      -- Stable pseudo-random trimming: avoid chronological bias without making
      -- identical reruns select different baseline measurements.
      ORDER BY FARM_FINGERPRINT(measurement_id), measurement_id
    ) AS ip_measurement_index
  FROM AllMeasurementsForTrimming am
),

TrimmedMeasurements AS (
  SELECT
    *
  FROM Enumerated
  WHERE ip_measurement_index <= CAST(FLOOR(0.4 * group_total_measurements) AS INT64)
),

ReAgg AS (
  SELECT
    src_asn,
    src_city,
    src_country,
    dst_site,
    ip_version,
    COUNT(DISTINCT client_ip) AS unique_ip_count_per_site,
    COUNT(*) AS measurement_count_per_site,
    ARRAY_AGG(measurement_id ORDER BY FARM_FINGERPRINT(measurement_id), measurement_id) AS keep_ids
  FROM TrimmedMeasurements
  GROUP BY src_asn, src_city, src_country, dst_site, ip_version
),

FilteredASCityPairs AS (
  SELECT
    src_asn,
    src_city,
    dst_site,
    ip_version,
    unique_ip_count_per_site,
    measurement_count_per_site,
    measurement_id
  FROM ReAgg,
       UNNEST(keep_ids) AS measurement_id
),

--------------------------------------------------------------------------------
-- C) Baseline arrays + current arrays + statistical tests
--------------------------------------------------------------------------------
BaselineMetrics AS (
  SELECT
    ndt.date AS ndt_date,
    ndt.client.Network.ASNumber AS src_asn,
    ndt.detection_src_city AS src_city,
    ndt.client.Geo.CountryCode AS src_country,
    ndt.server.Site AS dst_site,
    ndt.server.Geo.city AS dst_city,
    ndt.server.Geo.CountryCode AS dst_country,
    ndt.server.Network.ASNumber AS dst_asn,
    ndt.client.Network.ASName AS src_asn_name,
    ndt.ip_version,
    ndt.download_min_rtt AS rtt,
    ndt.download_throughput_mbps AS median_throughput,
    ndt.upload_throughput_mbps AS upload_throughput_mbps,
    ndt.download_loss_rate AS loss_rate,
    ndt.id AS test_id,
    COUNT(*) OVER (
      PARTITION BY
        ndt.client.Network.ASNumber,
        ndt.detection_src_city,
        ndt.server.Site,
        ndt.ip_version
    ) AS number_of_measurements_baseline,
    COUNT(DISTINCT ndt.client_ip) OVER (
      PARTITION BY
        ndt.client.Network.ASNumber,
        ndt.detection_src_city,
        ndt.server.Site,
        ndt.ip_version
    ) AS number_of_unique_src_ips_baseline
  FROM MeasurementsWithGroup ndt
  JOIN FilteredASCityPairs f
    ON ndt.id = f.measurement_id
  WHERE
    ndt.partition_date >= '${ONE_WEEK_EARLIER}'
    AND ndt.partition_date < '${DAY}'
),


BaselineRTTArrays AS (
  SELECT
    src_asn,
    src_city,
    dst_site,
    ip_version,
    ARRAY_AGG(rtt IGNORE NULLS ORDER BY FARM_FINGERPRINT(test_id), test_id) AS baseline_rtt_array,
    ARRAY_AGG(median_throughput IGNORE NULLS ORDER BY FARM_FINGERPRINT(test_id), test_id) AS baseline_throughput_array,
    ARRAY_AGG(upload_throughput_mbps IGNORE NULLS ORDER BY FARM_FINGERPRINT(test_id), test_id) AS baseline_upload_throughput_array
  FROM BaselineMetrics
  GROUP BY src_asn, src_city, dst_site, ip_version
),


BaselineLossArrays AS (
  SELECT
    src_asn,
    src_city,
    dst_site,
    ip_version,
    ARRAY_AGG(loss_rate IGNORE NULLS ORDER BY FARM_FINGERPRINT(test_id), test_id) AS baseline_loss_array,
    ARRAY_AGG(IF(loss_rate > 0.01, loss_rate, NULL) IGNORE NULLS ORDER BY FARM_FINGERPRINT(test_id), test_id) AS baseline_positive_loss_array
  FROM BaselineMetrics
  GROUP BY src_asn, src_city, dst_site, ip_version
),


BaselineMetricsAggregated AS (
  SELECT DISTINCT
    src_asn,
    src_city,
    src_country,
    dst_site,
    dst_city,
    dst_country,
    dst_asn,
    src_asn_name,
    ip_version,
    TRUE AS is_consistent,
    number_of_measurements_baseline,
    number_of_unique_src_ips_baseline,

    PERCENTILE_CONT(rtt, 0.5) OVER (
      PARTITION BY src_asn, src_city, dst_site, ip_version
    ) AS baseline_median_rtt,

    AVG(rtt) OVER (
      PARTITION BY src_asn, src_city, dst_site, ip_version
    ) AS baseline_mean_rtt,

    STDDEV(rtt) OVER (
      PARTITION BY src_asn, src_city, dst_site, ip_version
    ) AS baseline_std_rtt,

    PERCENTILE_CONT(median_throughput, 0.5) OVER (
      PARTITION BY src_asn, src_city, dst_site, ip_version
    ) AS baseline_median_throughput,

    AVG(median_throughput) OVER (
      PARTITION BY src_asn, src_city, dst_site, ip_version
    ) AS baseline_mean_throughput,

    PERCENTILE_CONT(upload_throughput_mbps, 0.5) OVER (
      PARTITION BY src_asn, src_city, dst_site, ip_version
    ) AS baseline_median_upload_throughput,

    PERCENTILE_CONT(loss_rate, 0.50) OVER (
      PARTITION BY src_asn, src_city, dst_site, ip_version
    ) AS baseline_median_loss,

    PERCENTILE_CONT(loss_rate, 0.95) OVER (
      PARTITION BY src_asn, src_city, dst_site, ip_version
    ) AS baseline_p95_loss,

    SAFE_DIVIDE(
      SUM(CASE WHEN loss_rate > 0.01 THEN 1 ELSE 0 END) OVER (
        PARTITION BY src_asn, src_city, dst_site, ip_version
      ),
      COUNT(loss_rate) OVER (
        PARTITION BY src_asn, src_city, dst_site, ip_version
      )
    ) AS baseline_lossy_fraction,

    SUM(CASE WHEN loss_rate > 0.01 THEN 1 ELSE 0 END) OVER (
      PARTITION BY src_asn, src_city, dst_site, ip_version
    ) AS baseline_lossy_count

  FROM BaselineMetrics
),


CurrentRTTsPerGroup AS (
  SELECT
    ndt.client.Network.ASNumber AS src_asn,
    ndt.detection_src_city AS src_city,
    ndt.server.Site AS dst_site,
    ndt.ip_version,
    ARRAY_AGG(ndt.download_min_rtt IGNORE NULLS ORDER BY FARM_FINGERPRINT(ndt.id), ndt.id) AS current_rtt_array,
    ARRAY_AGG(ndt.download_throughput_mbps IGNORE NULLS ORDER BY FARM_FINGERPRINT(ndt.id), ndt.id) AS current_throughput_array,
    ARRAY_AGG(ndt.upload_throughput_mbps IGNORE NULLS ORDER BY FARM_FINGERPRINT(ndt.id), ndt.id) AS current_upload_throughput_array,
    STDDEV(ndt.download_min_rtt) AS current_rtt_stddev
  FROM MeasurementsWithGroup ndt
  JOIN ConsistentSRCCounts c
    ON ndt.client_ip = c.client_ip
   AND ndt.ip_version = c.ip_version
  JOIN ConsistentIPs cip
    ON ndt.client_ip = cip.client_ip
   AND ndt.ip_version = cip.ip_version
  WHERE ndt.partition_date = '${DAY}'
  GROUP BY src_asn, src_city, dst_site, ndt.ip_version
),

CurrentLossPerGroup AS (
  SELECT
    ndt.client.Network.ASNumber AS src_asn,
    ndt.detection_src_city AS src_city,
    ndt.server.Site AS dst_site,
    ndt.ip_version,

    ARRAY_AGG(ndt.download_loss_rate IGNORE NULLS ORDER BY FARM_FINGERPRINT(ndt.id), ndt.id) AS current_loss_array,
    ARRAY_AGG(IF(ndt.download_loss_rate > 0.01, ndt.download_loss_rate, NULL) IGNORE NULLS ORDER BY FARM_FINGERPRINT(ndt.id), ndt.id)
      AS current_positive_loss_array,

    COUNTIF(ndt.download_loss_rate > 0.01) AS current_lossy_count,
    COUNT(ndt.download_loss_rate) AS current_loss_total
  FROM MeasurementsWithGroup ndt
  JOIN ConsistentSRCCounts c
    ON ndt.client_ip = c.client_ip
   AND ndt.ip_version = c.ip_version
  JOIN ConsistentIPs cip
    ON ndt.client_ip = cip.client_ip
   AND ndt.ip_version = cip.ip_version
  WHERE ndt.partition_date = '${DAY}'
  GROUP BY src_asn, src_city, dst_site, ndt.ip_version
),

CombinedRTTs AS (
  SELECT
    c.src_asn,
    c.src_city,
    c.dst_site,
    c.ip_version,

    c.current_rtt_array,
    c.current_throughput_array,
    c.current_upload_throughput_array,

    cl.current_loss_array,
    cl.current_positive_loss_array,
    cl.current_lossy_count,
    cl.current_loss_total,

    b.baseline_rtt_array,
    b.baseline_throughput_array,
    b.baseline_upload_throughput_array,

    bl.baseline_loss_array,
    bl.baseline_positive_loss_array,

    c.current_rtt_stddev,

    (
      SELECT PERCENTILE_CONT(val, 0.50) OVER()
      FROM UNNEST(baseline_rtt_array) AS val
      LIMIT 1
    ) AS baseline_median_rtt,

    (
      SELECT PERCENTILE_CONT(val, 0.50) OVER()
      FROM UNNEST(baseline_throughput_array) AS val
      LIMIT 1
    ) AS baseline_median_throughput,

    (
      SELECT PERCENTILE_CONT(val, 0.50) OVER()
      FROM UNNEST(baseline_upload_throughput_array) AS val
      LIMIT 1
    ) AS baseline_median_upload_throughput

  FROM CurrentRTTsPerGroup c
  JOIN CurrentLossPerGroup cl
    ON c.src_asn = cl.src_asn
   AND c.src_city = cl.src_city
   AND c.dst_site = cl.dst_site
   AND c.ip_version = cl.ip_version
  JOIN BaselineRTTArrays b
    ON c.src_asn = b.src_asn
   AND c.src_city = b.src_city
   AND c.dst_site = b.dst_site
   AND c.ip_version = b.ip_version
  JOIN BaselineLossArrays bl
    ON c.src_asn = bl.src_asn
   AND c.src_city = bl.src_city
   AND c.dst_site = bl.dst_site
   AND c.ip_version = bl.ip_version
),

-- SubsampledGroups AS (
--   SELECT
--     src_asn,
--     src_city,
--     dst_site,
--     ip_version,

--     IF(
--       ARRAY_LENGTH(current_rtt_array) > 25,
--       ARRAY(
--         SELECT x
--         FROM UNNEST(current_rtt_array) AS x
--         ORDER BY RAND()
--         LIMIT 25
--       ),
--       current_rtt_array
--     ) AS current_rtt_array,

--     IF(
--       ARRAY_LENGTH(current_throughput_array) > 25,
--       ARRAY(
--         SELECT x
--         FROM UNNEST(current_throughput_array) AS x
--         ORDER BY RAND()
--         LIMIT 25
--       ),
--       current_throughput_array
--     ) AS current_throughput_array,

--     IF(
--       ARRAY_LENGTH(current_upload_throughput_array) > 25,
--       ARRAY(
--         SELECT x
--         FROM UNNEST(current_upload_throughput_array) AS x
--         ORDER BY RAND()
--         LIMIT 25
--       ),
--       current_upload_throughput_array
--     ) AS current_upload_throughput_array,

--     IF(
--       ARRAY_LENGTH(baseline_rtt_array) > ,
--       ARRAY(
--         SELECT x
--         FROM UNNEST(baseline_rtt_array) AS x
--         ORDER BY RAND()
--         LIMIT 25
--       ),
--       baseline_rtt_array
--     ) AS baseline_rtt_array,

--     IF(
--       ARRAY_LENGTH(baseline_throughput_array) > 25,
--       ARRAY(
--         SELECT x
--         FROM UNNEST(baseline_throughput_array) AS x
--         ORDER BY RAND()
--         LIMIT 25
--       ),
--       baseline_throughput_array
--     ) AS baseline_throughput_array,

--     IF(
--       ARRAY_LENGTH(baseline_upload_throughput_array) > 25,
--       ARRAY(
--         SELECT x
--         FROM UNNEST(baseline_upload_throughput_array) AS x
--         ORDER BY RAND()
--         LIMIT 25
--       ),
--       baseline_upload_throughput_array
--     ) AS baseline_upload_throughput_array,

--     current_rtt_stddev,
--     baseline_median_rtt,
--     baseline_median_throughput,
--     baseline_median_upload_throughput
--   FROM CombinedRTTs
-- ),

CandidateGroups AS (
  SELECT
    *,
    (
      SELECT PERCENTILE_CONT(x, 0.50) OVER()
      FROM UNNEST(current_rtt_array) AS x
      LIMIT 1
    ) AS current_median_rtt,

    (
      SELECT PERCENTILE_CONT(x, 0.50) OVER()
      FROM UNNEST(current_throughput_array) AS x
      LIMIT 1
    ) AS current_median_throughput,

    (
      SELECT PERCENTILE_CONT(x, 0.50) OVER()
      FROM UNNEST(current_upload_throughput_array) AS x
      LIMIT 1
    ) AS current_median_upload_throughput,

    (
      SELECT PERCENTILE_CONT(x, 0.95) OVER()
      FROM UNNEST(current_loss_array) AS x
      LIMIT 1
    ) AS current_p95_loss,

    SAFE_DIVIDE(current_lossy_count, NULLIF(current_loss_total, 0)) AS current_lossy_fraction,

    (
      SELECT COUNTIF(x > 0.01)
      FROM UNNEST(baseline_loss_array) AS x
    ) AS baseline_lossy_count,

    ARRAY_LENGTH(baseline_loss_array) AS baseline_loss_total,

    SAFE_DIVIDE(
      (
        SELECT COUNTIF(x > 0.01)
        FROM UNNEST(baseline_loss_array) AS x
      ),
      NULLIF(ARRAY_LENGTH(baseline_loss_array), 0)
    ) AS baseline_lossy_fraction

  FROM CombinedRTTs
  WHERE
    ARRAY_LENGTH(current_rtt_array) > 2
    AND ARRAY_LENGTH(baseline_rtt_array) > 2
),
-- Mann-Whitney U and Welch in SQL on the full arrays. Unnesting the very arrays
-- the JS UDFs used guarantees identical inputs. Side 1 = current day, side 2 =
-- baseline, matching the argument order of the old array UDF calls.
TestValues AS (
  SELECT src_asn, src_city, dst_site, ip_version, 'rtt' AS metric, 1 AS is_current, x
  FROM CandidateGroups, UNNEST(current_rtt_array) AS x
  UNION ALL
  SELECT src_asn, src_city, dst_site, ip_version, 'rtt', 0, x
  FROM CandidateGroups, UNNEST(baseline_rtt_array) AS x
  UNION ALL
  SELECT src_asn, src_city, dst_site, ip_version, 'download', 1, x
  FROM CandidateGroups, UNNEST(current_throughput_array) AS x
  UNION ALL
  SELECT src_asn, src_city, dst_site, ip_version, 'download', 0, x
  FROM CandidateGroups, UNNEST(baseline_throughput_array) AS x
  UNION ALL
  SELECT src_asn, src_city, dst_site, ip_version, 'upload', 1, x
  FROM CandidateGroups, UNNEST(current_upload_throughput_array) AS x
  UNION ALL
  SELECT src_asn, src_city, dst_site, ip_version, 'upload', 0, x
  FROM CandidateGroups, UNNEST(baseline_upload_throughput_array) AS x
  UNION ALL
  SELECT src_asn, src_city, dst_site, ip_version, 'loss_severity', 1, x
  FROM CandidateGroups, UNNEST(current_positive_loss_array) AS x
  UNION ALL
  SELECT src_asn, src_city, dst_site, ip_version, 'loss_severity', 0, x
  FROM CandidateGroups, UNNEST(baseline_positive_loss_array) AS x
),

-- Average ranks with ties: a value shared by t observations, preceded by `before`
-- observations, gets rank before + (t + 1) / 2. Ranks are half-integers and every
-- sum stays far below 2^53, so R1 is exact in FLOAT64 regardless of summation order.
RankSums AS (
  SELECT
    src_asn, src_city, dst_site, ip_version, metric,
    CAST(SUM(c) AS FLOAT64) AS n1,
    CAST(SUM(t - c) AS FLOAT64) AS n2,
    SUM(c * (before + (t + 1) / 2)) AS r1,
    SUM(CAST(t AS FLOAT64) * (CAST(t AS FLOAT64) * t - 1)) AS tie_correction
  FROM (
    SELECT
      *,
      SUM(t) OVER (
        PARTITION BY src_asn, src_city, dst_site, ip_version, metric
        ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
      ) - t AS before
    FROM (
      SELECT src_asn, src_city, dst_site, ip_version, metric, x,
        COUNT(*) AS t, SUM(is_current) AS c
      FROM TestValues
      GROUP BY src_asn, src_city, dst_site, ip_version, metric, x
    )
  )
  GROUP BY src_asn, src_city, dst_site, ip_version, metric
),

-- Same formulas as the old mann_whitney_u UDF: U = min(U1, U2), continuity-corrected
-- Z = min(0, U - meanU + 0.5) / stdU with tie correction, two-sided normal p.
MannWhitneyResults AS (
  SELECT
    src_asn, src_city, dst_site, ip_version, metric,
    IF(n1 < 1 OR n2 < 1, NULL, STRUCT(
      u AS U,
      IEEE_DIVIDE(LEAST(0, u - mean_u + 0.5), std_u) AS Z,
      2 * (1 - normal_cdf_as(ABS(IEEE_DIVIDE(LEAST(0, u - mean_u + 0.5), std_u)))) AS p_value,
      mean_u AS meanU,
      std_u AS stdU
    )) AS mw
  FROM (
    SELECT
      *,
      LEAST(u1, n1 * n2 - u1) AS u,
      (n1 * n2) / 2 AS mean_u,
      SQRT((n1 * n2 / 12) * ((n1 + n2 + 1)
        - IEEE_DIVIDE(tie_correction, (n1 + n2) * (n1 + n2 - 1)))) AS std_u
    FROM (SELECT *, n1 * n2 + (n1 * (n1 + 1)) / 2 - r1 AS u1 FROM RankSums)
  )
),

-- Welch from full-data moments; welch_from_moments is a scalar JS UDF (no arrays).
WelchResults AS (
  SELECT
    src_asn, src_city, dst_site, ip_version, metric,
    welch_from_moments(
      COUNTIF(is_current = 1), AVG(IF(is_current = 1, x, NULL)), VAR_SAMP(IF(is_current = 1, x, NULL)),
      COUNTIF(is_current = 0), AVG(IF(is_current = 0, x, NULL)), VAR_SAMP(IF(is_current = 0, x, NULL))
    ) AS welch
  FROM TestValues
  WHERE metric IN ('rtt', 'download', 'upload')
  GROUP BY src_asn, src_city, dst_site, ip_version, metric
),

StatisticalTestsResults AS (
  SELECT
    src_asn,
    src_city,
    dst_site,
    ip_version,

    mw_rtt.mw AS mann_whitney,
    w_rtt.welch AS t_test_result,
    ARRAY_LENGTH(current_rtt_array) AS current_number_of_measurements,
    ARRAY_LENGTH(baseline_rtt_array) AS baseline_number_of_measurements,
    -- Upload availability is only ~54% of paired download rows.  The RTT-shaped
    -- candidate gate above therefore does not guarantee enough upload evidence
    -- for three distribution tests.  Carry explicit upload counts into the
    -- verdict CTE and require the measured 10/25 minimum there.
    ARRAY_LENGTH(current_upload_throughput_array) AS current_upload_sample_count,
    ARRAY_LENGTH(baseline_upload_throughput_array) AS baseline_upload_sample_count,
    current_rtt_stddev,

    mw_dl.mw AS mann_whitney_throughput,

    w_dl.welch AS t_test_result_throughput,

    wasserstein_permutation_test(
      capped(current_throughput_array), capped(baseline_throughput_array), w1_permutations(),
      w1_seed(src_asn, src_city, dst_site, ip_version, 'download')
    ) AS wasserstein_throughput_result,

    mw_ul.mw AS mann_whitney_upload_throughput,

    w_ul.welch AS t_test_result_upload_throughput,

    wasserstein_permutation_test(
      capped(current_upload_throughput_array), capped(baseline_upload_throughput_array), w1_permutations(),
      w1_seed(src_asn, src_city, dst_site, ip_version, 'upload')
    ) AS wasserstein_upload_throughput_result,

    -- Loss occurrence: one-sided two-proportion z-test
    baseline_lossy_count,
    baseline_loss_total,
    current_lossy_count,
    current_loss_total,
    baseline_lossy_fraction,
    current_lossy_fraction,

    SAFE_DIVIDE(
      baseline_lossy_count + current_lossy_count,
      NULLIF(baseline_loss_total + current_loss_total, 0)
    ) AS pooled_lossy_fraction,

    SAFE_DIVIDE(
      current_lossy_fraction - baseline_lossy_fraction,
      NULLIF(
        SQRT(
          SAFE_DIVIDE(
            (SAFE_DIVIDE(baseline_lossy_count + current_lossy_count,
                         NULLIF(baseline_loss_total + current_loss_total, 0)))
            *
            (1 - SAFE_DIVIDE(baseline_lossy_count + current_lossy_count,
                             NULLIF(baseline_loss_total + current_loss_total, 0))),
            1
          ) *
          (
            SAFE_DIVIDE(1.0, NULLIF(current_loss_total, 0))
            +
            SAFE_DIVIDE(1.0, NULLIF(baseline_loss_total, 0))
          )
        ),
        0
      )
    ) AS z_loss_occurrence,

    -- Optional p-value approximation thresholding can be done from z directly.
    -- For one-sided alpha=0.05, compare z > 1.645.

    -- Loss severity test: among lossy tests only
    CASE
      WHEN ARRAY_LENGTH(current_positive_loss_array) >= 5
       AND ARRAY_LENGTH(baseline_positive_loss_array) >= 5
      THEN mw_loss.mw
      ELSE NULL
    END AS mann_whitney_loss_severity,

    SAFE_DIVIDE(
      ARRAY_LENGTH((
        SELECT ARRAY_AGG(rtt)
        FROM UNNEST(current_rtt_array) AS rtt
        WHERE rtt > baseline_median_rtt + 5
      )),
      ARRAY_LENGTH(current_rtt_array)
    ) AS anomaly_ratio_rtt,

    SAFE_DIVIDE(
      ARRAY_LENGTH((
        SELECT ARRAY_AGG(x)
        FROM UNNEST(current_throughput_array) AS x
        WHERE x < baseline_median_throughput
      )),
      ARRAY_LENGTH(current_throughput_array)
    ) AS anomaly_ratio_throughput,

    SAFE_DIVIDE(
      ARRAY_LENGTH((
        SELECT ARRAY_AGG(x)
        FROM UNNEST(current_upload_throughput_array) AS x
        WHERE x IS NOT NULL AND x < baseline_median_upload_throughput
      )),
      ARRAY_LENGTH(current_upload_throughput_array)
    ) AS anomaly_ratio_upload_throughput

  FROM CandidateGroups
  LEFT JOIN (SELECT * EXCEPT (metric) FROM MannWhitneyResults WHERE metric = 'rtt') mw_rtt
    USING (src_asn, src_city, dst_site, ip_version)
  LEFT JOIN (SELECT * EXCEPT (metric) FROM MannWhitneyResults WHERE metric = 'download') mw_dl
    USING (src_asn, src_city, dst_site, ip_version)
  LEFT JOIN (SELECT * EXCEPT (metric) FROM MannWhitneyResults WHERE metric = 'upload') mw_ul
    USING (src_asn, src_city, dst_site, ip_version)
  LEFT JOIN (SELECT * EXCEPT (metric) FROM MannWhitneyResults WHERE metric = 'loss_severity') mw_loss
    USING (src_asn, src_city, dst_site, ip_version)
  LEFT JOIN (SELECT * EXCEPT (metric) FROM WelchResults WHERE metric = 'rtt') w_rtt
    USING (src_asn, src_city, dst_site, ip_version)
  LEFT JOIN (SELECT * EXCEPT (metric) FROM WelchResults WHERE metric = 'download') w_dl
    USING (src_asn, src_city, dst_site, ip_version)
  LEFT JOIN (SELECT * EXCEPT (metric) FROM WelchResults WHERE metric = 'upload') w_ul
    USING (src_asn, src_city, dst_site, ip_version)
),

CurrentDayAggregatedBase AS (
  SELECT
    TRUE AS is_consistent,
    ndt.client.Network.ASNumber AS src_asn,
    ndt.client.Geo.CountryCode AS src_country,
    ndt.client.Network.ASName AS src_asn_name,
    AVG(ndt.client.Geo.Latitude) AS src_lat,
    AVG(ndt.client.Geo.Longitude) AS src_lon,
    ndt.detection_src_city AS src_city,
    ndt.detection_src_state AS src_state,
    ndt.server.Network.ASNumber AS dst_asn,
    ndt.server.Geo.CountryCode AS dst_country,
    ndt.server.Site AS dst_site,
    ndt.server.Geo.city AS dst_city,
    ndt.server.Geo.Latitude AS dst_lat,
    ndt.server.Geo.Longitude AS dst_lon,
    ndt.ip_version,
    CAST(AVG(b.number_of_unique_src_ips_baseline) AS INT64) AS unique_ip_count_per_site,
    CAST(AVG(b.number_of_measurements_baseline) AS INT64) AS measurement_count_per_site,

    CAST('${DAY}' AS TIMESTAMP) AS current_day_ts,

    ARRAY_AGG(ndt.download_min_rtt IGNORE NULLS ORDER BY ndt.download_min_rtt)
      AS current_rtt_values,
    ARRAY_AGG(ndt.download_throughput_mbps IGNORE NULLS ORDER BY ndt.download_throughput_mbps)
      AS current_throughput_values,
    ARRAY_AGG(ndt.upload_throughput_mbps IGNORE NULLS ORDER BY ndt.upload_throughput_mbps)
      AS current_upload_throughput_values,
    ARRAY_AGG(ndt.download_loss_rate IGNORE NULLS ORDER BY ndt.download_loss_rate)
      AS current_loss_values,
    SAFE_DIVIDE(
      COUNTIF(ndt.download_loss_rate > 0.01),
      COUNT(ndt.download_loss_rate)
    ) AS current_lossy_fraction,
    COUNTIF(ndt.download_loss_rate > 0.01) AS current_lossy_count,
    COUNT(ndt.download_loss_rate) AS current_loss_total,

    AVG(ndt.download_min_rtt) AS mean_rtt,
    -- Exact percentiles are added in CurrentDayAggregated below. BigQuery's
    -- approximate aggregate changed the loss verdict for boundary groups on
    -- identical reruns.

    MIN(ndt.client_name) AS client_name
  FROM MeasurementsWithGroup ndt
  JOIN ConsistentSRCCounts c
    ON ndt.client_ip = c.client_ip
   AND ndt.ip_version = c.ip_version
  JOIN ConsistentIPs cip
    ON ndt.client_ip = cip.client_ip
   AND ndt.ip_version = cip.ip_version
  JOIN BaselineMetricsAggregated b
    ON ndt.client.Network.ASNumber = b.src_asn
   AND ndt.detection_src_city = b.src_city
   AND ndt.server.Site = b.dst_site
   AND ndt.ip_version = b.ip_version
  WHERE ndt.partition_date = '${DAY}'
  GROUP BY
    src_asn, src_city, dst_site, dst_city, dst_asn, dst_country,
    src_country, src_asn_name, is_consistent, src_state, dst_lat, dst_lon,
    ndt.ip_version
),

CurrentDayAggregated AS (
  SELECT
    b.* EXCEPT (
      current_rtt_values, current_throughput_values,
      current_upload_throughput_values, current_loss_values
    ),
    (SELECT PERCENTILE_CONT(x, 0.50) OVER() FROM UNNEST(current_rtt_values) x LIMIT 1)
      AS median_rtt,
    (SELECT PERCENTILE_CONT(x, 0.50) OVER() FROM UNNEST(current_throughput_values) x LIMIT 1)
      AS median_throughput,
    (SELECT PERCENTILE_CONT(x, 0.50) OVER()
     FROM UNNEST(current_upload_throughput_values) x LIMIT 1) AS median_upload_throughput,
    (SELECT PERCENTILE_CONT(x, 0.50) OVER() FROM UNNEST(current_loss_values) x LIMIT 1)
      AS median_loss_rate,
    (SELECT PERCENTILE_CONT(x, 0.95) OVER() FROM UNNEST(current_loss_values) x LIMIT 1)
      AS current_p95_loss,
    (SELECT PERCENTILE_CONT(x, 0.20) OVER() FROM UNNEST(current_rtt_values) x LIMIT 1)
      AS current_20th_rtt
  FROM CurrentDayAggregatedBase b
),

DayLevelAnomaly AS (
  SELECT
    c.is_consistent,
    c.src_asn,
    c.src_country,
    c.src_asn_name,
    c.src_lat,
    c.src_lon,
    COALESCE(c.src_state, 'Unknown') AS src_state,
    c.dst_lat,
    c.dst_lon,
    c.src_city,
    c.dst_site,
    c.dst_city,
    c.dst_asn,
    c.dst_country,
    c.ip_version,

    -- Baseline stats
    b.baseline_median_rtt,
    b.baseline_mean_rtt,
    b.baseline_std_rtt,
    b.baseline_median_throughput,
    b.baseline_mean_throughput,
    b.baseline_median_upload_throughput,
    b.baseline_median_loss,
    b.baseline_p95_loss,
    b.baseline_lossy_fraction,
    b.baseline_lossy_count,
    b.number_of_measurements_baseline,
    b.number_of_unique_src_ips_baseline,

    -- Current stats
    c.median_rtt,
    c.mean_rtt,
    c.median_throughput,
    c.median_upload_throughput,
    c.median_loss_rate,
    c.current_20th_rtt,
    c.unique_ip_count_per_site,
    c.measurement_count_per_site,
    c.current_day_ts,
    c.current_p95_loss,
    c.current_lossy_fraction,
    c.current_lossy_count,
    c.current_loss_total,

    -- Tests (nullable for non-candidate groups)
    st.t_test_result AS t_test_latency,
    st.mann_whitney  AS mann_whitney_latency,
    st.mann_whitney_throughput,
    st.wasserstein_throughput_result,
    st.mann_whitney_upload_throughput,
    st.wasserstein_upload_throughput_result,
    st.mann_whitney_loss_severity,
    st.z_loss_occurrence,

    -- Ratios (nullable for non-candidate groups)
    st.anomaly_ratio_rtt,
    st.anomaly_ratio_throughput,
    st.anomaly_ratio_upload_throughput,


    -- Anomaly flags + ratios
    IF(
      st.t_test_result IS NOT NULL
      AND st.mann_whitney IS NOT NULL
      AND ((st.t_test_result.p_value < 0.05 OR st.mann_whitney.p_value < 0.05)
        AND (c.median_rtt >= b.baseline_median_rtt + 5)),
      1, 0
    ) AS anomaly_rtt,

    IF(
      st.t_test_result_throughput IS NOT NULL
      AND st.mann_whitney_throughput IS NOT NULL
      AND st.wasserstein_throughput_result IS NOT NULL
      AND st.t_test_result_throughput.p_value < 0.05
      AND st.mann_whitney_throughput.p_value < 0.05
      AND st.wasserstein_throughput_result.p_value < 0.05
      AND SAFE_DIVIDE(
            (c.median_throughput - b.baseline_median_throughput),
            NULLIF(b.baseline_median_throughput, 0)
          ) <= -0.20,
      1, 0
    ) AS anomaly_throughput,

    IF(
      st.current_upload_sample_count >= 10
      AND st.baseline_upload_sample_count >= 25
      AND st.t_test_result_upload_throughput IS NOT NULL
      AND st.mann_whitney_upload_throughput IS NOT NULL
      AND st.wasserstein_upload_throughput_result IS NOT NULL
      AND st.t_test_result_upload_throughput.p_value < 0.05
      AND st.mann_whitney_upload_throughput.p_value < 0.05
      AND st.wasserstein_upload_throughput_result.p_value < 0.05
      AND SAFE_DIVIDE(
            (c.median_upload_throughput - b.baseline_median_upload_throughput),
            NULLIF(b.baseline_median_upload_throughput, 0)
          ) <= -0.20,
      1, 0
    ) AS anomaly_upload_throughput,

    IF(
      st.z_loss_occurrence IS NOT NULL
      AND st.z_loss_occurrence > 1.645
      AND c.current_lossy_fraction >= 0.10
      AND c.current_lossy_fraction >= b.baseline_lossy_fraction + 0.10
      AND (
        st.mann_whitney_loss_severity IS NULL
        OR st.mann_whitney_loss_severity.p_value < 0.05
        OR c.current_p95_loss >= GREATEST(0.03, b.baseline_p95_loss + 0.02)
      ),
      1, 0
    ) AS anomaly_loss_ratio,

    (c.median_throughput - b.baseline_median_throughput) AS difference_throughput,
    (c.median_upload_throughput - b.baseline_median_upload_throughput) AS difference_upload_throughput,
    (c.median_rtt - b.baseline_median_rtt) AS difference_latency,

    c.client_name
  FROM CurrentDayAggregated c
  JOIN BaselineMetricsAggregated b
    ON c.src_asn  = b.src_asn
   AND c.src_city = b.src_city
   AND c.dst_site = b.dst_site
   AND c.ip_version = b.ip_version
  LEFT JOIN StatisticalTestsResults st
    ON c.src_asn  = st.src_asn
   AND c.src_city = st.src_city
   AND c.dst_site = st.dst_site
   AND c.ip_version = st.ip_version
),

--------------------------------------------------------------------------------
-- D) Group-level anomaly counts (this is what topology step joins on)
--------------------------------------------------------------------------------
AnomalyCounts AS (
  SELECT
    src_asn,
    src_country,
    src_asn_name,
    src_city,
    AVG(src_lat) AS src_lat,
    AVG(src_lon) AS src_lon,
    src_state,
    AVG(dst_lat) AS dst_lat,
    AVG(dst_lon) AS dst_lon,
    dst_site,
    dst_city,
    dst_asn,
    dst_country,
    ip_version,

    baseline_median_rtt,
    baseline_median_throughput,
    baseline_median_upload_throughput,
    baseline_median_loss,
    baseline_p95_loss,
    baseline_lossy_fraction,
    baseline_lossy_count,

    is_consistent,

    MAX(unique_ip_count_per_site) AS unique_ip_count_per_site,
    MAX(measurement_count_per_site) AS measurement_count_per_site,
    MAX(number_of_measurements_baseline) AS number_of_measurements_baseline,
    MAX(number_of_unique_src_ips_baseline) AS number_of_unique_src_ips_baseline,
    COUNT(*) AS total_group_rows,

    MIN(anomaly_ratio_throughput) AS anomaly_ratio_throughput,
    MIN(anomaly_ratio_upload_throughput) AS anomaly_ratio_upload_throughput,
    MIN(anomaly_ratio_rtt) AS anomaly_ratio_rtt,
    MIN(anomaly_loss_ratio) AS anomaly_loss_ratio,

    MIN(difference_latency) AS difference_latency,
    MIN(difference_throughput) AS difference_throughput,
    MIN(difference_upload_throughput) AS difference_upload_throughput,

    ARRAY_AGG(
      wasserstein_throughput_result
      ORDER BY TO_JSON_STRING(wasserstein_throughput_result) LIMIT 1
    )[OFFSET(0)] AS wasserstein_throughput_result,
    ARRAY_AGG(
      wasserstein_upload_throughput_result
      ORDER BY TO_JSON_STRING(wasserstein_upload_throughput_result) LIMIT 1
    )[OFFSET(0)] AS wasserstein_upload_throughput_result,

    ARRAY_AGG(
      mann_whitney_latency ORDER BY TO_JSON_STRING(mann_whitney_latency) LIMIT 1
    )[OFFSET(0)] AS mann_whitney_latency,
    ARRAY_AGG(
      mann_whitney_throughput ORDER BY TO_JSON_STRING(mann_whitney_throughput) LIMIT 1
    )[OFFSET(0)] AS mann_whitney_throughput,
    ARRAY_AGG(
      mann_whitney_upload_throughput
      ORDER BY TO_JSON_STRING(mann_whitney_upload_throughput) LIMIT 1
    )[OFFSET(0)] AS mann_whitney_upload_throughput,

    MIN(z_loss_occurrence) AS z_loss_occurrence,
    ARRAY_AGG(
      mann_whitney_loss_severity
      ORDER BY TO_JSON_STRING(mann_whitney_loss_severity) LIMIT 1
    )[OFFSET(0)] AS mann_whitney_loss_severity,

    ARRAY_AGG(
      t_test_latency ORDER BY TO_JSON_STRING(t_test_latency) LIMIT 1
    )[OFFSET(0)] AS t_test_latency,

    MIN(client_name) AS client_name,

    SUM(anomaly_rtt) AS anomaly_rtt_count,
    SUM(anomaly_throughput) AS anomaly_throughput_count,
    SUM(anomaly_upload_throughput) AS anomaly_upload_throughput_count,
    SUM(anomaly_loss_ratio) AS anomaly_loss_rate_count,

    CAST('${DAY}' AS DATE) AS partition_date,

    -- The granularity every number in this row is computed at, and the exact
    -- key grouped on above. The explicit INSERT list makes schema evolution and
    -- rollback safe; these fields remain last for compatibility with the ALTER.
    -- See docs/proposals/2026-08-group-granularity.md.
    '${DETECTION_GRANULARITY}' AS detection_granularity,
    src_city AS src_group_label,
    'ipinfo' AS client_geo_source
  FROM DayLevelAnomaly
  GROUP BY
    src_asn,
    src_city,
    dst_site,
    dst_city,
    dst_asn,
    dst_country,
    src_country,
    ip_version,
    baseline_median_rtt,
    baseline_median_throughput,
    baseline_median_upload_throughput,
    baseline_median_loss,
    baseline_p95_loss,
    baseline_lossy_fraction,
    baseline_lossy_count,
    src_asn_name,
    src_state,
    is_consistent
)

SELECT * FROM AnomalyCounts;
