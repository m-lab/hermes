-- Compact per-measurement forward hops, one partition per pipeline day.
--
-- Read by step 06's as_contribution attribution, which compares each unexplained
-- anomalous group's anomaly-day traceroutes with the same group's non-anomalous
-- traceroutes from the previous 7 days. Caching the hops here means each
-- events_with_as_and_geoloc partition is scanned once (~23 GiB) instead of once per
-- date that needs it as baseline (8x). Filled by 06_forward_hops_cache_union.sql.
--
-- Derived from step 04's output: --delete-first clears it with the other derived
-- tables, so a re-run of 04 cannot leave a stale cache behind.
CREATE TABLE IF NOT EXISTS `mlab-collaboration.${DS}.forward_hops_daily`
(
  partition_date DATE,
  id STRING,
  src_dst_pair STRING,
  dst_asn INT64,
  is_forward_anomaly BOOL,
  d_ndt_rtt FLOAT64,             -- download MinRTT minus the group's baseline median
  ndt_loss_rate FLOAT64,
  baseline_median_loss FLOAT64,
  hops ARRAY<STRUCT<
    ttl INT64,
    addr STRING,
    asn STRING,
    asn_metro STRING,
    rtt FLOAT64
  >>
)
PARTITION BY partition_date
CLUSTER BY src_dst_pair;
