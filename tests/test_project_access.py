"""An account without access to the target project gets instructions, not a bare 403."""

from __future__ import annotations

import pytest
from google.api_core.exceptions import Forbidden

from hermes.pipeline import union


class _Client:
    def __init__(self, exc=None):
        self.exc = exc
        self.configs = []

    def query(self, sql, job_config=None):
        self.configs.append(job_config)
        if self.exc:
            raise self.exc


_DENIED = Forbidden(
    "Access Denied: Project mlab-collaboration: User does not have "
    "bigquery.jobs.create permission in project mlab-collaboration."
)


def test_access_check_is_a_dry_run():
    client = _Client()
    union.check_project_access("my-project", client)
    assert client.configs[0].dry_run is True


def test_default_project_denied_explains_hermes_project(monkeypatch):
    monkeypatch.delenv("HERMES_PROJECT", raising=False)
    with pytest.raises(SystemExit) as exc:
        union.check_project_access("mlab-collaboration", _Client(_DENIED))
    msg = str(exc.value)
    assert "HERMES_PROJECT is not set" in msg
    assert "scripts/init_project.sh" in msg and "bigquery.jobs.create" in msg


def test_own_project_denied_omits_the_unset_hint(monkeypatch):
    monkeypatch.setenv("HERMES_PROJECT", "my-project")
    with pytest.raises(SystemExit) as exc:
        union.check_project_access("my-project", _Client(_DENIED))
    assert "not set" not in str(exc.value)
    assert "'my-project'" in str(exc.value)
