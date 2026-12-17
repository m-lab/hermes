"""The allocation-free Wasserstein permutation loop must reproduce the old one exactly.

``wasserstein_permutation_test`` used to slice two new arrays and re-sort both on
every permutation. At B = 999 and the 20k-per-side cap that is ~600 MB of garbage
per group, and step 02 failed with "UDF out of memory" on 2026-12-12/14/15 although
every array reaching JS was capped. The rewrite sorts the pool once and relabels it
with the same RNG swaps, so it must agree with the old body bit for bit: distance
and p are compared with ``Object.is``, not a tolerance. The old body is frozen in
``golden/udf/wasserstein_permutation_test_v1.sql``.
"""

from __future__ import annotations

import json
import random
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from hermes.sql import paths

pytestmark = pytest.mark.skipif(shutil.which("node") is None, reason="needs node")

V1 = Path(__file__).parent / "golden" / "udf" / "wasserstein_permutation_test_v1.sql"


def _body(path: Path) -> str:
    match = re.search(r'r"""(.*?)"""', path.read_text(encoding="utf-8"), re.S)
    assert match
    return match.group(1)


def _sample(rng: random.Random, n: int, kind: str) -> list[float]:
    if kind == "lognormal":  # throughput-like, Mbps with 2 decimals
        return [round(rng.lognormvariate(3.0, 1.2), 2) for _ in range(n)]
    if kind == "ties":  # few distinct values
        return [float(rng.randint(0, 6)) for _ in range(n)]
    if kind == "signed":
        return [rng.uniform(-50.0, 50.0) for _ in range(n)]
    if kind == "constant":
        return [7.5] * n
    raise ValueError(kind)


def _cases() -> list[list]:
    rng = random.Random(20261216)
    shapes = [
        (1, 1, "lognormal"),
        (1, 9, "lognormal"),
        (3, 2, "signed"),
        (4, 4, "constant"),
        (25, 25, "ties"),
        (40, 3000, "lognormal"),
        (500, 500, "ties"),
        (777, 1201, "signed"),
        (2000, 2000, "lognormal"),
    ]
    rows = []
    for n_a, n_b, kind in shapes:
        for seed in (0, 1, 0xFFFFFFFF, rng.getrandbits(32)):
            a = _sample(rng, n_a, kind)
            b = [x * 0.9 for x in _sample(rng, n_b, kind)]  # a shifted alternative
            rows.append([a, b, 199, seed])
    # Identical distributions, and B values other than step 02's.
    same = _sample(rng, 300, "lognormal")
    rows += [[same, list(same), 199, 7], [same[:150], same[150:], 999, 8], [same, same[:10], 1, 9]]
    # The size the cap allows: the case that ran out of memory in BigQuery.
    rows.append([_sample(rng, 20000, "lognormal"), _sample(rng, 20000, "lognormal"), 50, 42])
    return rows


def _compare(rows: list[list]) -> dict:
    new = _body(paths.udf_path("wasserstein_permutation_test"))
    script = """
const data = JSON.parse(require('fs').readFileSync(0, 'utf8'));
const args = ['sample_a', 'sample_b', 'num_permutations', 'seed'];
const oldF = new Function(...args, data.old);
const newF = new Function(...args, data.new);
const bad = [];
data.rows.forEach((r, i) => {
  const o = oldF(...r), n = newF(...r);
  if (!Object.is(o.distance, n.distance) || !Object.is(o.p_value, n.p_value)) {
    bad.push({ i, old: o, new: n });
  }
});
console.log(JSON.stringify({ n: data.rows.length, bad }));
"""
    out = subprocess.run(
        ["node", "-e", script],
        input=json.dumps({"old": _body(V1), "new": new, "rows": rows}),
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(out.stdout)


def test_new_loop_is_bit_identical_to_v1():
    rows = _cases()
    result = _compare(rows)
    assert result["n"] == len(rows)
    assert result["bad"] == [], result["bad"][:5]


def test_loop_allocates_nothing_per_permutation():
    body = _body(paths.udf_path("wasserstein_permutation_test"))
    loop = body[body.index("for (let i = 0; i < numPerms; i++)") :]
    loop = loop[: loop.index("return {")]
    for forbidden in (
        ".slice(",
        ".sort(",
        ".concat(",
        "new ",
        "Array.from",
        "wassersteinDistanceCDF(",
    ):
        assert forbidden not in loop, forbidden
