-- One-time bootstrap for the public-format step's target table.
-- Idempotent: safe to run repeatedly. Run once before the first backfill,
-- e.g. via hermes.sql.loader.load_query + a BigQuery client (the DDL bills 0 bytes).
CREATE TABLE IF NOT EXISTS `mlab-collaboration.${DS}.events_explained_daily`
(
  src_asn INT64,
  src_city STRING,
  src_state STRING,
  src_country STRING,
  src_as_name STRING,
  src_organization STRING,
  dst_site STRING,
  dst_asn INT64,
  dst_city STRING,
  dst_country STRING,
  dst_as_name STRING,
  dst_organization STRING,
  ip_version STRING,
  partition_date DATE,
  baseline_median_rtt FLOAT64,
  baseline_median_throughput FLOAT64,
  median_daily_rtt FLOAT64,
  median_daily_throughput FLOAT64,
  mean_daily_rtt FLOAT64,
  mean_daily_throughput FLOAT64,
  anomaly_ratio_rtt FLOAT64,
  anomaly_ratio_throughput FLOAT64,
  observed_ips ARRAY<STRING>,
  source_events_org STRING,
  information_source STRING,
  is_interdomain STRING,
  fraction_anomalies_explained_by_edge FLOAT64,
  total_anomalous_sites INT64,
  source_events STRING,
  max_daily_forward_distance FLOAT64,
  max_baseline_forward_distance FLOAT64,
  max_daily_reverse_distance FLOAT64,
  max_baseline_reverse_distance FLOAT64,
  attribution_method STRING,
  confidence_tier STRING,
  detection_granularity STRING,
  src_metro STRING,
  src_group_label STRING,
  n_dayof INT64,
  src_match_granularity STRING,
  client_geo_source STRING,
  -- Baseline measurement count for this group, the companion to n_dayof. Last,
  -- because that is where ALTER TABLE ADD COLUMN puts it on an already-created
  -- table; a fresh CREATE has to agree with an altered one.
  n_baseline INT64,
  -- Upload parity block. Keep this exact append order synchronized with
  -- add_upload_anomaly_columns.sql and step 07's explicit INSERT list.
  baseline_median_upload_throughput FLOAT64,
  median_daily_upload_throughput FLOAT64,
  mean_daily_upload_throughput FLOAT64,
  anomaly_ratio_upload_throughput FLOAT64,
  upload_anomaly_sites INT64,
  total_anomalous_sites_all_signals INT64,
  anomaly_signals ARRAY<STRING>,
  -- Why an unresolved group has no culprit (as_contribution attribution). Appended
  -- last to match add_unattributed_reason_column.sql and step 07's INSERT list.
  unattributed_reason STRING
)
PARTITION BY partition_date;
