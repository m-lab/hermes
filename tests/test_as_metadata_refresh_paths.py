"""The as_metadata refresh must generate its inputs where the upload reads them.

The monthly as-metadata.service on hermes-ec2 failed on 2026-11-02 after 22
minutes of generation: ``--mpl-repo`` defaulted to the laptop layout
(``~/Documents/GitHub/missing-peering-links``), and an explicit base beats
``HERMES_AS_METADATA_DIR``, so the files went to ``/root/Documents/...`` inside a
``--rm`` container -- while ``update_as_metadata(date)`` resolved the base on its
own, from the environment, and found nothing. hermes.as_metadata has had no new
snapshot since 2026-07-01.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from hermes.enrichment.as_metadata.paths import as_metadata_input_paths
from hermes.pipeline import refresh_topology_tables as rtt

DATE = "2026-11-02"


@pytest.fixture
def recorded(monkeypatch):
    seen: dict[str, Path] = {}

    def fake_generate(date, mpl_repo, python_exe, regenerate):
        seen["generated"] = as_metadata_input_paths(date, mpl_repo)["footprint"]

    def fake_update(date, base=None):
        seen["uploaded"] = as_metadata_input_paths(date, base)["footprint"]
        return True

    monkeypatch.setattr(rtt, "generate_as_metadata_inputs", fake_generate)
    monkeypatch.setattr(rtt, "update_as_metadata", fake_update)
    return seen


def test_env_dir_is_used_by_generation_and_upload(monkeypatch, tmp_path, recorded):
    monkeypatch.setenv("HERMES_AS_METADATA_DIR", str(tmp_path))
    rtt.refresh_as_metadata(DATE, None, sys.executable, regenerate=False, skip_generation=False)
    assert recorded["generated"] == recorded["uploaded"]
    assert recorded["generated"].is_relative_to(tmp_path)


def test_explicit_dir_is_used_by_generation_and_upload(monkeypatch, tmp_path, recorded):
    monkeypatch.setenv("HERMES_AS_METADATA_DIR", "/somewhere/else")
    rtt.refresh_as_metadata(DATE, str(tmp_path), sys.executable, False, False)
    assert recorded["generated"] == recorded["uploaded"]
    assert recorded["generated"].is_relative_to(tmp_path)


def test_cli_does_not_default_to_the_laptop_layout(monkeypatch):
    captured: dict[str, object] = {}

    def fake_refresh(date, mpl_repo, python_exe, regenerate, skip_generation):
        captured["mpl_repo"] = mpl_repo

    monkeypatch.setattr(rtt, "refresh_as_metadata", fake_refresh)
    monkeypatch.setattr(
        sys, "argv", ["x", "--date", DATE, "--as-metadata", "--skip-bgp", "--skip-ixp"]
    )
    rtt.main()
    assert captured["mpl_repo"] is None, "let HERMES_AS_METADATA_DIR decide"
