-- Why an unexplained anomalous group got no culprit, one row per group and day.
--
-- Written by step 06 (as_contribution attribution) for every anomalous group the
-- correlation set-cover left unexplained and the per-AS contribution test could
-- not localize. Step 07 copies the reason into events_explained_daily for the
-- group's unresolved row. Identity components are stored split so step 07 joins
-- on them directly instead of re-parsing the pair string.
CREATE TABLE IF NOT EXISTS `mlab-collaboration.${DS}.unattributed_reasons`
(
  partition_date DATE,
  src_dst_pair STRING,
  src_asn STRING,
  src_group_label STRING,
  dst_site STRING,
  ip_version STRING,
  -- route_change | latency_not_on_traced_path | throughput_drop_no_loss_or_latency |
  -- throughput_drop_with_loss | inconsistent_hop_evidence | insufficient_baseline |
  -- no_forward_traces
  unattributed_reason STRING,
  detail STRING                  -- route_change: last AS shared with the baseline path
)
PARTITION BY partition_date;
