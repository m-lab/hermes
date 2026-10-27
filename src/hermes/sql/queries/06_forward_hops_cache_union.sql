-- Fill forward_hops_daily for ${DAY}. Parameters: ${DAY}, ${DS}
--
-- Forward hops only: reverse-traceroute hop RTTs are not used for attribution.
-- TTL 1 is dropped because step 03 synthesizes it as the server itself with
-- RTT 0, and unanswered hops (RTT -1) carry no timing. Group identity and the
-- forward-anomaly predicate match 06_correlation_tomography_prepare_union.sql.
--
-- Hops are flattened and re-aggregated rather than built with ARRAY(SELECT ...):
-- BigQuery cannot de-correlate the place_canonical_metro join inside a
-- per-row array subquery.
INSERT INTO `mlab-collaboration.${DS}.forward_hops_daily`
WITH m AS (
  SELECT
    e.partition_date,
    e.id,
    CONCAT(e.src_asn, ' - ', e.src_group_label, ' - ', e.dst_site, ' - ', e.ip_version) AS src_dst_pair,
    SAFE_CAST(e.dst_asn AS INT64) AS dst_asn,
    (
      (e.anomaly_ratio_rtt >= 0.8 AND e.ndt_rtt > e.baseline_median_rtt + 5 AND e.anomaly_rtt_count >= 0.5)
      OR (e.anomaly_ratio_throughput >= 0.8 AND e.ndt_throughput < e.baseline_median_throughput
          AND e.anomaly_throughput_count >= 0.5)
    ) AS is_forward_anomaly,
    e.ndt_rtt - e.baseline_median_rtt AS d_ndt_rtt,
    e.ndt_loss_rate,
    e.baseline_median_loss,
    e.forward_updated_node_details AS fwd
  FROM `mlab-collaboration.${DS}.events_with_as_and_geoloc` AS e
  WHERE e.partition_date = '${DAY}' AND DATE(e.window_start) >= e.partition_date
)
SELECT
  m.partition_date,
  m.id,
  m.src_dst_pair,
  m.dst_asn,
  m.is_forward_anomaly,
  m.d_ndt_rtt,
  m.ndt_loss_rate,
  m.baseline_median_loss,
  ARRAY_AGG(
    IF(
      n.ttl IS NULL,
      NULL,
      STRUCT(
        n.ttl AS ttl,
        n.addr AS addr,
        CAST(n.associated_asn AS STRING) AS asn,
        CONCAT(CAST(n.associated_asn AS STRING), '-', COALESCE(n.metro, al.canon_metro, n.place)) AS asn_metro,
        n.rtts AS rtt
      )
    )
    IGNORE NULLS ORDER BY n.ttl
  ) AS hops
FROM m
LEFT JOIN UNNEST(m.fwd) AS n ON n.ttl > 1 AND n.rtts > 0 AND n.addr IS NOT NULL
LEFT JOIN `mlab-collaboration.${DS}.place_canonical_metro` AS al ON al.place = n.place
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8;
