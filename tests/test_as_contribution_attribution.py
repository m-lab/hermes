"""Unit tests for the per-AS contribution attribution that replaces path_local."""

import pandas as pd
import pytest

from hermes.pipeline import as_contribution_attribution as ac

PAIR = "300 - Springfield-Illinois-US - ord01 - v4"

# Baseline path: server AS 100 in metro A, transit 200 in metro B, client 300 in metro C.
BASE = [
    (2, "s1", "100", "A", 1.0),
    (3, "s2", "100", "A", 2.0),
    (4, "t1", "200", "B", 10.0),
    (5, "t2", "200", "B", 11.0),
    (6, "c1", "300", "C", 20.0),
    (7, "c2", "300", "C", 21.0),
]


def _rows(tid, anom, hops, d_ndt=20.0, loss=0.01, base_loss=0.01, dst_asn="100"):
    return [
        {
            "src_dst_pair": PAIR,
            "id": tid,
            "is_anom_day": anom,
            "d_ndt_rtt": d_ndt,
            "ndt_loss_rate": loss,
            "baseline_median_loss": base_loss,
            "dst_asn": dst_asn,
            "ttl": ttl,
            "addr": addr,
            "asn": asn,
            "asn_metro": f"{asn}-{metro}",
            "rtt": rtt,
        }
        for ttl, addr, asn, metro, rtt in hops
    ]


def _shift(hops, addrs, ms):
    return [(t, a, s, m, r + ms if a in addrs else r) for t, a, s, m, r in hops]


def _frame(anom_hops, n_anom=4, n_base=6, base_hops=BASE, **kw):
    rows = []
    for i in range(n_base):
        rows += _rows(f"b{i}", False, base_hops, **kw)
    for i in range(n_anom):
        hops = anom_hops(i) if callable(anom_hops) else anom_hops
        rows += _rows(f"a{i}", True, hops, **kw)
    return pd.DataFrame(rows)


def test_interior_congestion_persisting_downstream_is_a_node_blame():
    # transit exit hop and everything after it +20 ms; transit entry unchanged
    df = _frame(_shift(BASE, {"t2", "c1", "c2"}, 20.0))
    r = ac.attribute_pair(df)
    assert r["granularity"] == "node" and r["entity"] == "200-B"
    assert r["tier"] == "persistent" and r["role"] == "transit"
    assert r["increase_ms"] == pytest.approx(20.0)


def test_increase_at_entry_hop_is_blamed_on_the_link_into_the_as():
    df = _frame(_shift(BASE, {"t1", "t2", "c1", "c2"}, 20.0))
    r = ac.attribute_pair(df)
    assert r["granularity"] == "edge" and r["entity"] == "100-A - 200-B"
    assert r["is_interdomain"] == "interdomain"


def test_single_hop_spike_not_carried_downstream_is_rejected():
    df = _frame(_shift(BASE, {"t2"}, 20.0))
    assert ac.attribute_pair(df) == {"reason": ac.INCONSISTENT}


def test_standing_shift_at_last_responsive_hop_is_kept():
    df = _frame(_shift(BASE, {"c1", "c2"}, 15.0))
    r = ac.attribute_pair(df)
    assert r["tier"] == "last_hop_shift" and r["role"] == "client"
    assert r["increase_ms"] == pytest.approx(15.0)


def test_spiky_last_hop_is_rejected():
    # one anomaly-day trace sits at baseline -> no standing shift
    df = _frame(lambda i: BASE if i == 0 else _shift(BASE, {"c1", "c2"}, 100.0))
    assert ac.attribute_pair(df) == {"reason": ac.INCONSISTENT}


def test_route_change_is_reported_not_attributed():
    detour = [(t, a.replace("t", "x"), "400" if s == "200" else s, m, r) for t, a, s, m, r in BASE]
    r = ac.attribute_pair(_frame(_shift(detour, {"x1", "x2", "c1", "c2"}, 30.0)))
    assert r == {"reason": ac.ROUTE_CHANGE, "detail": "100"}


@pytest.mark.parametrize(
    "loss,expected", [(0.01, ac.THROUGHPUT_NO_LOSS), (0.05, ac.THROUGHPUT_WITH_LOSS)]
)
def test_throughput_anomaly_without_latency_is_labelled_by_loss(loss, expected):
    rows = []
    for i in range(6):
        rows += _rows(f"b{i}", False, BASE, d_ndt=0.0)
    for i in range(4):
        rows += _rows(f"a{i}", True, BASE, d_ndt=0.0, loss=loss)
    assert ac.attribute_pair(pd.DataFrame(rows)) == {"reason": expected}


def test_latency_anomaly_invisible_on_the_traced_path():
    assert ac.attribute_pair(_frame(BASE, d_ndt=20.0)) == {"reason": ac.LATENCY_NOT_ON_PATH}


def test_missing_baseline_and_missing_traces():
    assert ac.attribute_pair(_frame(BASE, n_base=0)) == {"reason": ac.INSUFFICIENT_BASELINE}
    out = ac.attribute(_frame(BASE), [PAIR, "1 - X-Y-US - lga01 - v6"])
    assert out["1 - X-Y-US - lga01 - v6"] == {"reason": ac.NO_FORWARD_TRACES}


def test_gcp_hosted_server_hops_count_as_server_side():
    base = [(t, a, "15169" if s == "100" else s, m, r) for t, a, s, m, r in BASE]
    df = _frame(
        _shift(base, {"s2", "t1", "t2", "c1", "c2"}, 20.0), base_hops=base, dst_asn="396982"
    )
    r = ac.attribute_pair(df)
    assert r["role"] == "server"


def test_split_pair_handles_delimiter_inside_label_and_legacy_rows():
    assert ac.split_pair("1 - Er Rachidia-Meknès - Tafilalet-MA - rba01 - v4") == (
        "1",
        "Er Rachidia-Meknès - Tafilalet-MA",
        "rba01",
        "v4",
    )
    assert ac.split_pair("1 - Paris-IDF-FR - par01") == ("1", "Paris-IDF-FR", "par01", None)


def test_rows_carry_parseable_endpoints_for_step_07():
    node = ac.attribute_pair(_frame(_shift(BASE, {"t2", "c1", "c2"}, 20.0)))
    h = ac.hyperedge_row(PAIR, node, "2026-07-20")
    # step 07 inner-joins AS metadata on from_asn/to_asn: both must be set
    assert (h["from_asn"], h["to_asn"]) == ("200", "200")
    assert h["attribution_method"] == "as_contribution" and h["confidence_tier"] == "persistent"
    assert h["anomalous_src_dst_pairs_impacted"] == [PAIR]
    m = ac.multigran_row(PAIR, node, "2026-07-20")
    assert (m["granularity"], m["entity"]) == ("node", "200-B")
    reason = ac.reason_row(PAIR, {"reason": ac.ROUTE_CHANGE}, "2026-07-20")
    assert (reason["src_asn"], reason["dst_site"], reason["ip_version"]) == ("300", "ord01", "v4")


@pytest.mark.parametrize(
    "name", ["06_forward_hops_cache_union.sql", "06_as_contribution_hops_union.sql"]
)
def test_staging_run_never_touches_the_production_hop_cache(name):
    from hermes.pipeline import correlation_tomography as ct

    sql = ct._load_dataset_query(name, {"DAY": "2026-07-20"}, dataset="hermes_staging")
    assert "mlab-collaboration.hermes_union.forward_hops_daily" not in sql
    assert "mlab-collaboration.hermes_union.events_with_as_and_geoloc" not in sql
    assert "mlab-collaboration.hermes_staging.forward_hops_daily" in sql


def test_cache_drops_the_synthetic_server_hop_and_unanswered_hops():
    from hermes.sql import loader

    sql = loader.load_query("06_forward_hops_cache_union.sql", {"DAY": "2026-07-20"})
    assert "n.ttl > 1 AND n.rtts > 0" in sql


def test_detour_inside_the_blamed_as_is_a_route_change_not_congestion():
    # same AS sequence, but AS 200 now goes B -> D (another city) and adds 30 ms
    detour = [
        (2, "s1", "100", "A", 1.0),
        (3, "s2", "100", "A", 2.0),
        (4, "t1", "200", "B", 10.0),
        (5, "t3", "200", "D", 41.0),
        (6, "c1", "300", "C", 50.0),
        (7, "c2", "300", "C", 51.0),
    ]
    assert ac.attribute_pair(_frame(detour)) == {
        "reason": ac.ROUTE_CHANGE,
        "detail": "200 (intra-AS)",
    }


def test_metro_relabel_outside_the_blamed_as_does_not_block_a_blame():
    # congestion inside AS 200; the client AS's hops are geolocated to a new metro
    anom = [
        (t, a, s, "E" if s == "300" else m, r + 20.0 if a in {"t2", "c1", "c2"} else r)
        for t, a, s, m, r in BASE
    ]
    r = ac.attribute_pair(_frame(anom))
    assert r["entity"] == "200-B" and r["tier"] == "persistent"
