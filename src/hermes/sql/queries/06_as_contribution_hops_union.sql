-- Hop rows for as_contribution attribution. Parameters: ${DAY}, ${DS}, @pairs
--
-- Anomaly-day rows are the group's forward-anomalous measurements on ${DAY};
-- baseline rows are its NON-anomalous measurements on the 7 previous days.
SELECT
  f.partition_date = DATE '${DAY}' AS is_anom_day,
  f.id,
  f.src_dst_pair,
  CAST(f.dst_asn AS STRING) AS dst_asn,
  f.d_ndt_rtt,
  f.ndt_loss_rate,
  f.baseline_median_loss,
  h.ttl,
  h.addr,
  h.asn,
  h.asn_metro,
  h.rtt
FROM `mlab-collaboration.${DS}.forward_hops_daily` AS f, UNNEST(f.hops) AS h
WHERE f.partition_date BETWEEN DATE_SUB(DATE '${DAY}', INTERVAL 7 DAY) AND DATE '${DAY}'
  AND f.src_dst_pair IN UNNEST(@pairs)
  AND (
    (f.partition_date = DATE '${DAY}' AND f.is_forward_anomaly)
    OR (f.partition_date < DATE '${DAY}' AND NOT f.is_forward_anomaly)
  );
