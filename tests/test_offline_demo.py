"""The offline demo must reproduce the BigQuery Phase-D output for its shipped sample.

The sample's ``expected/`` files were written by the BigQuery pipeline from the same
inputs, so this pins the offline path and the nightly path to the same compute
functions: a change to Phase D that alters its output fails here until the sample
is regenerated (``scripts/build_offline_sample.py``).
"""

from __future__ import annotations

import copy
import json

import pytest

from hermes.pipeline import offline_demo as od


@pytest.fixture(scope="module")
def results():
    return od.run_sample(od.DEFAULT_SAMPLE)


def _expected(table: str) -> list[dict]:
    return json.loads((od.DEFAULT_SAMPLE / "expected" / f"{table}.json").read_text())


@pytest.mark.parametrize("name, table", od.OUTPUTS.items())
def test_offline_output_matches_bigquery(results, name, table):
    expected = _expected(table)
    assert expected, f"empty expected output for {table}"
    assert od.compare(results[name], expected) == (len(expected), 0, 0)


def test_compare_detects_a_changed_value(results):
    rows = copy.deepcopy(results["verdicts"])
    rows[0]["div_forward"] = rows[0]["div_forward"] + 1e-6
    assert od.compare(rows, _expected("temporal_path_verdicts"))[1:] == (1, 1)


def test_compare_detects_a_missing_row(results):
    expected = _expected("correlation_hyperedges_tomography_v2")
    assert od.compare(results["hyperedges"][1:], expected)[1:] == (0, 1)


def test_compare_is_on_value_not_python_type():
    # An INTEGER column streamed as 2.0 (pandas float64) reads back from BigQuery as 2.
    assert od.compare([{"iteration_number": 2.0}], [{"iteration_number": 2}]) == (1, 0, 0)
    assert od.compare([{"iteration_number": 2.5}], [{"iteration_number": 2}]) == (0, 1, 1)


def test_compare_tolerates_last_bit_float_noise():
    # The same Fisher p-value computed on x86_64 and on arm64 (observed 2026-12-03).
    assert od.compare([{"p": 3.725066390654998e-05}], [{"p": 3.7250663906550e-05}]) == (1, 0, 0)
    assert od.compare([{"p": 3.7250e-05}], [{"p": 3.7251e-05}]) == (0, 1, 1)


def test_cli_exits_zero_and_writes_outputs(tmp_path, capsys):
    assert od.main(["--out", str(tmp_path)]) == 0
    assert "All outputs match." in capsys.readouterr().out
    assert {p.name for p in tmp_path.iterdir()} == {f"{t}.json" for t in od.OUTPUTS.values()}
