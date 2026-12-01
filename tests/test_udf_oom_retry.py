"""A step that fails with BigQuery's intermittent "UDF out of memory" is retried once.

Step 02 failed this way on the 2026-11-24 and 2026-11-29 nightlies (2026-11-23 and
2026-11-28) with normal input sizes; each identical rerun succeeded. Without a
retry the whole day is lost until someone reruns it. A failed statement commits
nothing, and the step scripts are a single INSERT, DELETE + INSERT, or a
transaction, so re-running the script once is safe.
"""

from __future__ import annotations

import logging

import pytest
from google.api_core.exceptions import BadRequest

from hermes.pipeline import union

UDF_OOM = BadRequest(
    "400 GET https://bigquery.googleapis.com/...: Resources exceeded during query "
    "execution: UDF out of memory.. at [364:1]"
)


class _Job:
    def __init__(self, outcome):
        self.outcome = outcome
        self.job_id = "job"
        self.total_bytes_billed = 0

    def result(self):
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return []


@pytest.fixture
def attempts(monkeypatch):
    outcomes: list[object] = []
    calls: list[str] = []

    class _Client:
        def __init__(self, *_a, **_k):
            pass

        def query(self, sql):
            calls.append(sql)
            return _Job(outcomes.pop(0))

    monkeypatch.setattr(union.bigquery, "Client", _Client)
    monkeypatch.setattr(union.time, "sleep", lambda _s: None)
    return outcomes, calls


def test_udf_oom_is_retried_once_and_then_succeeds(attempts, caplog):
    outcomes, calls = attempts
    outcomes += [UDF_OOM, "ok"]
    with caplog.at_level(logging.WARNING):
        job = union.execute_query("SELECT 1", "p", "02 for 2026-11-28")
    assert len(calls) == 2 and job.outcome == "ok"
    assert any("UDF out of memory" in r.getMessage() for r in caplog.records)


def test_a_second_udf_oom_is_raised(attempts):
    outcomes, calls = attempts
    outcomes += [UDF_OOM, UDF_OOM]
    with pytest.raises(BadRequest, match="UDF out of memory"):
        union.execute_query("SELECT 1", "p")
    assert len(calls) == 2


def test_other_errors_are_not_retried(attempts):
    outcomes, calls = attempts
    outcomes += [BadRequest("Syntax error: Unexpected identifier"), "ok"]
    with pytest.raises(BadRequest, match="Syntax error"):
        union.execute_query("SELECT 1", "p")
    assert len(calls) == 1


def test_success_runs_once(attempts):
    outcomes, calls = attempts
    outcomes += ["ok"]
    union.execute_query("SELECT 1", "p")
    assert len(calls) == 1
