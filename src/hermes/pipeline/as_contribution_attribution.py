"""Single-group culprit attribution by per-AS RTT contribution (BlameIt's active stage).

Replaces the old path-local fallback (``path_local_attribution.localize_on_path``) for
the anomalous groups the correlation set-cover leaves unexplained. The old method
blamed the first hop whose latency flag fired; because forward TTL 1 is a synthetic
server row with RTT 0, that was always TTL 2, i.e. the server's own upstream.

This method compares each group's anomaly-day forward traceroutes against the SAME
group's non-anomalous traceroutes from the previous 7 days (BlameIt, Jin et al.,
SIGCOMM'19, active stage), then refines and verifies the blame:

1. Route change: the modal anomaly-day AS path never appears in the baseline.
2. Per-AS contribution (RTT at the AS's last hop minus the previous AS's last hop);
   blame the AS with the largest median increase if it clears
   ``max(min_increase_ms, ndt_share * NDT min-RTT increase)``.
3. Refine inside that AS to an (AS, metro) segment, and to the link entering it when
   the increase appears at the segment's entry hop.
4. Intra-AS route change: the blamed AS's own metro sequence on the anomaly day is
   absent from the baseline (a detour inside the AS, not congestion).
5. Verify on hop addresses. Either the increase persists on >= 2 downstream hops
   (tier ``persistent``), or, when the blamed hop is the last responsive one, even the
   lowest anomaly-day sample sits above the baseline (tier ``last_hop_shift``). ICMP
   slow-path and rate-limiting spikes fail both.

Groups that cannot be localized get an ``unattributed_reason`` instead of a culprit.
Thresholds were chosen on 2026-10-20 (one day; untuned).
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass

import pandas as pd

METHOD = "as_contribution"

#: Server hosting ASes whose traceroute hops appear under a different ASN.
#: GCP-hosted M-Lab sites report AS396982 but their hops map to Google's AS15169.
SERVER_AS_ALIASES: dict[str, frozenset[str]] = {"396982": frozenset({"15169"})}

# unattributed_reason values
ROUTE_CHANGE = "route_change"
LATENCY_NOT_ON_PATH = "latency_not_on_traced_path"
THROUGHPUT_NO_LOSS = "throughput_drop_no_loss_or_latency"
THROUGHPUT_WITH_LOSS = "throughput_drop_with_loss"
INCONSISTENT = "inconsistent_hop_evidence"
INSUFFICIENT_BASELINE = "insufficient_baseline"
NO_FORWARD_TRACES = "no_forward_traces"


@dataclass(frozen=True)
class Params:
    min_increase_ms: float = 5.0
    ndt_share: float = 0.5  # AS increase must be >= this share of the NDT increase
    rtt_anomaly_ms: float = 5.0  # NDT min-RTT increase separating latency from throughput anomalies
    refine_share: float = 0.5  # a metro segment must carry this share of the AS increase
    border_share: float = 0.5  # ... and the entry link this share of the segment's
    carry_share: float = 0.7  # downstream hops must show this share of the exit-hop increase
    carry_hops: float = 0.8  # ... on at least this share of downstream hops
    min_downstream_hops: int = 2
    min_anomaly_traces: int = 2
    min_baseline_traces: int = 3
    standing_shift_ms: float = 5.0
    metro_change_share: float = 0.5  # anomaly-day traces on an unseen intra-AS metro path
    loss_rise: float = 0.005  # 0.5 percentage points


DEFAULT_PARAMS = Params()


def _compress(seq: list) -> tuple:
    return tuple(x for i, x in enumerate(seq) if i == 0 or x != seq[i - 1])


def _is_server_as(asn: str | None, server_asn: str | None) -> bool:
    if not asn or not server_asn:
        return False
    return asn == server_asn or asn in SERVER_AS_ALIASES.get(server_asn, frozenset())


def _segments(trace: pd.DataFrame, key: str) -> list[dict]:
    """Consecutive runs of ``key`` along one trace, with entry/exit RTTs."""
    vals, asns, rtts = trace[key].tolist(), trace["asn"].tolist(), trace["rtt"].tolist()
    out, prev_exit, prev_key, i = [], 0.0, "server", 0
    while i < len(vals):
        j = i
        while j + 1 < len(vals) and vals[j + 1] == vals[i]:
            j += 1
        out.append(
            {
                "key": vals[i],
                "asn": asns[i],
                "prev_key": prev_key,
                "contrib": rtts[j] - prev_exit,
                "border": rtts[i] - prev_exit,
            }
        )
        prev_exit, prev_key, i = rtts[j], vals[i], j + 1
    return out


def _segment_stats(g: pd.DataFrame, key: str) -> pd.DataFrame:
    """Median contribution and entry-link delta per segment, anomaly day vs baseline."""
    rows = []
    for (tid, is_anom), t in g.groupby(["id", "is_anom_day"], sort=False):
        for s in _segments(t, key):
            rows.append({"id": tid, "is_anom_day": is_anom, **s})
    if not rows:
        return pd.DataFrame()
    s = pd.DataFrame(rows)
    agg = (
        s.groupby(["is_anom_day", "key", "asn"])
        .agg(
            contrib=("contrib", "median"),
            border=("border", "median"),
            n=("id", "nunique"),
            prev_key=("prev_key", lambda v: v.mode().iloc[0]),
        )
        .reset_index()
    )
    a, b = agg[agg.is_anom_day], agg[~agg.is_anom_day]
    m = a.merge(b, on=["key", "asn"], suffixes=("_a", "_b"))
    m["contrib_inc"] = m.contrib_a - m.contrib_b
    m["border_inc"] = m.border_a - m.border_b
    return m


def _hop_stats(g: pd.DataFrame, p: Params) -> pd.DataFrame:
    """Per hop address: anomaly-day vs baseline RTT."""
    rows = []
    for addr, h in g.groupby("addr", sort=False):
        a, b = h[h.is_anom_day], h[~h.is_anom_day]
        if a.id.nunique() < p.min_anomaly_traces or b.id.nunique() < p.min_baseline_traces:
            continue
        rows.append(
            {
                "addr": addr,
                "ttl": a.ttl.median(),
                "asn": a.asn.iloc[0],
                "asn_metro": a.asn_metro.iloc[0],
                "inc": a.rtt.median() - b.rtt.median(),
                "min_shift": a.rtt.min() - b.rtt.median(),
                "n_a": a.id.nunique(),
            }
        )
    return pd.DataFrame(rows)


def _verify(
    hops: pd.DataFrame, blamed: pd.Series, thr: float, p: Params
) -> tuple[str | None, float]:
    """Return (tier, magnitude_ms); tier is None when the evidence is inconsistent."""
    exit_hop = hops.loc[hops[blamed].ttl.idxmax()]
    down = hops[hops.ttl > exit_hop.ttl]
    if len(down) >= p.min_downstream_hops:
        carried = (down.inc >= p.carry_share * exit_hop.inc).mean()
        if exit_hop.inc >= thr and carried >= p.carry_hops:
            return "persistent", float(exit_hop.inc)
        return None, float(exit_hop.inc)
    if exit_hop.n_a >= p.min_baseline_traces and exit_hop.min_shift >= p.standing_shift_ms:
        return "last_hop_shift", float(exit_hop.min_shift)
    return None, float(exit_hop.min_shift)


def _intra_as_route_change(g_as: pd.DataFrame, asns: set[str], p: Params) -> str | None:
    """The AS whose internal metro path changed, if any of ``asns`` did.

    The AS-level route check cannot see traffic that crosses the same ASes but a
    different path inside one of them (e.g. via another city); the detour's extra
    distance then looks like a standing latency increase. Only the blamed ASes'
    own metro sequences are compared, and the new sequence must appear on most
    anomaly-day traces, so day-to-day geolocation noise elsewhere on the path does
    not turn into a route change.
    """
    for asn in sorted(asns):
        h = g_as[(g_as.asn == asn) & g_as.asn_metro.notna()]
        seqs = {
            (tid, is_anom): _compress(t.asn_metro.tolist())
            for (tid, is_anom), t in h.groupby(["id", "is_anom_day"], sort=False)
        }
        base = {s for (_, is_anom), s in seqs.items() if not is_anom}
        anom = [s for (_, is_anom), s in seqs.items() if is_anom]
        if not base or not anom:
            continue
        unseen = sum(s not in base for s in anom) / len(anom)
        if unseen >= p.metro_change_share:
            return asn
    return None


def _unlocalized_reason(g_anom: pd.DataFrame, d_ndt: float, p: Params) -> str:
    if d_ndt >= p.rtt_anomaly_ms:
        return LATENCY_NOT_ON_PATH
    per_trace = g_anom.drop_duplicates("id")
    loss_rise = (per_trace.ndt_loss_rate - per_trace.baseline_median_loss).median()
    return THROUGHPUT_WITH_LOSS if loss_rise >= p.loss_rise else THROUGHPUT_NO_LOSS


def attribute_pair(g: pd.DataFrame, p: Params = DEFAULT_PARAMS) -> dict:
    """Attribute one group. ``g`` holds its hop rows (anomaly day + baseline).

    Returns either ``{"entity": ..., "granularity": ..., "tier": ..., ...}`` or
    ``{"reason": <unattributed_reason>, ...}``.
    """
    g = g[g.rtt > 0].sort_values(["id", "ttl"])
    a_ids = g.loc[g.is_anom_day, "id"].unique()
    b_ids = g.loc[~g.is_anom_day, "id"].unique()
    if len(a_ids) == 0:
        return {"reason": NO_FORWARD_TRACES}
    if len(b_ids) == 0:
        return {"reason": INSUFFICIENT_BASELINE}
    d_ndt = float(g.loc[g.is_anom_day].drop_duplicates("id").d_ndt_rtt.median())
    server = None if g.dst_asn.isna().all() else str(g.dst_asn.dropna().iloc[0])
    g_as = g[g.asn.notna()]

    # 1. route change
    paths = {tid: _compress(t.asn.tolist()) for tid, t in g_as.groupby("id", sort=False)}
    a_paths = Counter(paths[i] for i in a_ids if i in paths)
    b_paths = Counter(paths[i] for i in b_ids if i in paths)
    if a_paths and b_paths:
        a_mod, b_mod = a_paths.most_common(1)[0][0], b_paths.most_common(1)[0][0]
        if a_mod not in b_paths:
            k = next(
                (i for i, (x, y) in enumerate(zip(a_mod, b_mod, strict=False)) if x != y),
                min(len(a_mod), len(b_mod)),
            )
            return {"reason": ROUTE_CHANGE, "detail": a_mod[k - 1] if k else "server"}

    # 2. per-AS contribution
    as_stats = _segment_stats(g_as, "asn")
    if as_stats.empty:
        return {"reason": INSUFFICIENT_BASELINE}
    thr = max(p.min_increase_ms, p.ndt_share * max(d_ndt, 0.0))
    top = as_stats.loc[as_stats.contrib_inc.idxmax()]
    if top.contrib_inc < thr:
        return {"reason": _unlocalized_reason(g[g.is_anom_day], d_ndt, p)}
    asn = top["asn"]

    # 3. refine to (AS, metro) and the link entering it
    granularity, entity, from_node, to_node = "AS", asn, asn, asn
    metro_stats = _segment_stats(g_as[g_as.asn_metro.notna()], "asn_metro")
    if not metro_stats.empty:
        cand = metro_stats[(metro_stats.asn == asn) & (metro_stats.n_b >= p.min_baseline_traces)]
        if not cand.empty:
            m = cand.loc[cand.contrib_inc.idxmax()]
            if m.contrib_inc >= p.refine_share * top.contrib_inc:
                if m.border_inc >= p.border_share * m.contrib_inc and m.prev_key_a != "server":
                    granularity, from_node, to_node = "edge", m.prev_key_a, m["key"]
                    entity = f"{from_node} - {to_node}"
                else:
                    granularity, entity, from_node, to_node = "node", m["key"], m["key"], m["key"]

    # 4. a different path inside the blamed AS(es) is a route change, not congestion
    changed = _intra_as_route_change(
        g_as, {str(from_node).split("-", 1)[0], str(to_node).split("-", 1)[0]}, p
    )
    if changed is not None:
        return {"reason": ROUTE_CHANGE, "detail": f"{changed} (intra-AS)"}

    # 5. verify on hop addresses
    hops = _hop_stats(g, p)
    if hops.empty:
        return {"reason": INSUFFICIENT_BASELINE}
    blamed = (hops.asn_metro == to_node) if granularity != "AS" else (hops.asn == asn)
    if not blamed.any():
        return {"reason": INSUFFICIENT_BASELINE}
    tier, magnitude = _verify(hops, blamed, thr, p)
    if tier is None:
        return {"reason": INCONSISTENT}

    from_asn = str(from_node).split("-", 1)[0]
    to_asn = str(to_node).split("-", 1)[0]
    if _is_server_as(to_asn, server):
        role = "server"
    elif to_asn == split_pair(g.src_dst_pair.iloc[0])[0]:
        role = "client"
    else:
        role = "transit"
    return {
        "entity": entity,
        "granularity": granularity,
        "tier": tier,
        "role": role,
        "from_node": from_node,
        "to_node": to_node,
        "is_interdomain": (
            "undetermined"
            if granularity == "AS"
            else ("interdomain" if from_asn != to_asn else "intradomain")
        ),
        "increase_ms": round(magnitude, 1),
        "ndt_increase_ms": round(d_ndt, 1),
    }


def attribute(
    hops: pd.DataFrame, targets: Iterable[str], p: Params = DEFAULT_PARAMS
) -> dict[str, dict]:
    """Attribute every target group; groups without any hop rows get NO_FORWARD_TRACES."""
    out: dict[str, dict] = {}
    groups = dict(tuple(hops.groupby("src_dst_pair", sort=False))) if len(hops) else {}
    for pair in targets:
        g = groups.get(pair)
        out[pair] = {"reason": NO_FORWARD_TRACES} if g is None else attribute_pair(g, p)
    return out


def describe(result: dict) -> str:
    """One-line human-readable reason, stored in the ``reason`` column."""
    if "reason" in result:
        return result["reason"]
    where = {
        "persistent": "persists on downstream hops",
        "last_hop_shift": "standing shift at the last responsive hop",
    }[result["tier"]]
    return (
        f"{result['role']}: +{result['increase_ms']} ms vs own 7-day baseline, {where} "
        f"(NDT min-RTT +{result['ndt_increase_ms']} ms)"
    )


def _split_node(node: str) -> tuple[str, str | None]:
    asn, _, metro = str(node).partition("-")
    return asn, (metro or None)


def hyperedge_row(pair: str, result: dict, day: str) -> dict:
    """A correlation_hyperedges_tomography_v2 row for a localized group.

    Not routed through compute_hyperedges(): these single-group blames must not
    count toward the culprit-node fractions of the correlation edges.
    """
    from_asn, from_metro = _split_node(result["from_node"])
    to_asn, to_metro = _split_node(result["to_node"])
    return {
        "edge_asn_metro": result["entity"],
        "day": day,
        "partition_date": day,
        "information_source": "forward",
        "is_interdomain": result["is_interdomain"],
        "src_dst_pairs_impacted": [pair],
        "anomalous_src_dst_pairs_impacted": [pair],
        "paths": [],
        "anomalies_explained_by_edge": 1,
        "from_asn": from_asn,
        "from_metro": from_metro,
        "from_asn_metro": result["from_node"] if from_metro else None,
        "to_asn": to_asn,
        "to_metro": to_metro,
        "to_asn_metro": result["to_node"] if to_metro else None,
        "attribution_method": METHOD,
        "confidence_tier": result["tier"],
        "reason": describe(result),
    }


def multigran_row(pair: str, result: dict, day: str) -> dict:
    """A correlation_culprits_multigranularity row for a localized group."""
    return {
        "day": day,
        "partition_date": day,
        "information_source": "forward",
        "granularity": result["granularity"],
        "entity": result["entity"],
        "attribution_method": METHOD,
        "demoted_from": None,
        "iteration_number": None,
        "anomalies_explained": 1,
        "ratio_anomaly": None,
        "p_value": None,
        "odds_ratio": None,
        "support_anomalous": None,
        "support_healthy": None,
        "anomalous_src_dst_pairs_impacted": [pair],
    }


def split_pair(pair: str) -> tuple[str, str, str, str | None]:
    """(src_asn, src_group_label, dst_site, ip_version) from a pair string.

    The label may itself contain the ' - ' delimiter, so read the fixed
    components from both ends (the same rule step 07 applies).
    """
    parts = pair.split(" - ")
    if parts[-1] in ("v4", "v6"):
        return parts[0], " - ".join(parts[1:-2]), parts[-2], parts[-1]
    return parts[0], " - ".join(parts[1:-1]), parts[-1], None


def reason_row(pair: str, result: dict, day: str) -> dict:
    src_asn, label, site, ipv = split_pair(pair)
    return {
        "partition_date": day,
        "src_dst_pair": pair,
        "src_asn": src_asn,
        "src_group_label": label,
        "dst_site": site,
        "ip_version": ipv,
        "unattributed_reason": result["reason"],
        "detail": result.get("detail"),
    }


__all__ = [
    "METHOD",
    "Params",
    "attribute",
    "attribute_pair",
    "describe",
    "hyperedge_row",
    "multigran_row",
    "reason_row",
    "split_pair",
]
