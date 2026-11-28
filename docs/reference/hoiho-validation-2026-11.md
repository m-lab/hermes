# HOIHO re-enable: staging validation (2026-11)

Evidence for PR #84 (`feat/hoiho-reenable`). Every number below can be
regenerated, for a few MiB, with `scripts/validation/hoiho/report_evidence.py`.

## What was tested

HOIHO router geolocation (CAIDA's hostname rules) was a silent no-op from
2026-06 to 2026-11: the lookup call was commented out and the VM's caches were
empty, so `hermes.geolocation` froze on 2026-06-23. Step 04 nevertheless kept
preferring it over IPinfo for the hostnames it held.

#84 re-enables the lookup. In step 04 a coordinate-bearing HOIHO row is admitted
only when it is:

- the only location (`hoiho_only`),
- within 100 km of IPinfo/RIPE (`hoiho_agree`), or
- in a city where the hop's AS has a PeeringDB facility (`hoiho_facility`), and
  no M-Lab site's RTT refutes it.

Hostnames that name an address pool (they embed the IP, or contain `static`,
`dsl`, `pool`, …) never get a HOIHO location.

## Design

Each date is run twice in `hermes_staging` on **one shared step 02/03 output**,
so every difference comes from step 04's geolocation logic, not from step 03's
run-to-run nondeterminism:

| Arm | Code | Geolocation table |
|---|---|---|
| A | step 04 as on `main` | production's frozen copy |
| D | #84 | refreshed by HOIHO, then filtered by the admissibility rules |

Dates: 2026-11-16 (quiet), 2026-11-19 (busy), 2026-11-21, 2026-11-23. Runs were
driven by `scripts/validation/hoiho/run_ab_dates.sh` on `hermes-ec2`.

## Measures, and what they can and cannot show

- **Speed-of-light check (reverse path):** step 04's `distance_rtt_check`. A hop
  is "Above threshold" when the fibre time to its location exceeds the RTT
  measured to it. Fewer failures means fewer physically impossible locations.
  The check is path-cumulative, so one misplaced hop can fail later hops too.
- **Per-address RTT verdict (forward path):** step 04's own rule. A location is
  refuted if, from some M-Lab site, `rtt_q10 × 100 km < distance − 100 km`, where
  `rtt_q10` is the 10th-percentile RTT over at least 3 traceroutes. The bound
  can only *refute* a location; it never confirms one. Most moves under ~100 km
  are undecidable.
- **Every location counts.** An address can carry several locations within one
  arm (for example, one observation refuted and another not). "Fixed" means arm
  A has a refuted location and arm D has none; "regressed" is the reverse. An
  earlier version of this analysis picked one arbitrary location per address
  and reported 67–78 fixes that shifted from run to run. The per-location
  counts below do not depend on that choice.
- **Culprit changes:** the number of (client group, site, IP version) keys whose
  blamed organisation set differs between the arms. There is no ground truth for
  attribution, so this is a measure of *change*, not of correctness.

## Results

| Date | Rows A = D | Reverse "Above threshold" A → D | Addresses fixed | Regressed | Refuted in both | Forward hops on a refuted location A → D | Culprit changes |
|---|---|---|---|---|---|---|---|
| 2026-11-16 | yes | 6.35% → 4.56% | 93 | **0** | 2 | 39,913 → 918 | 61 / 1,364 |
| 2026-11-19 | yes | 6.07% → 4.28% | 101 | **0** | 2 | 43,178 → 701 | 84 / 1,659 |
| 2026-11-21 | yes | 5.96% → 4.31% | 84 | **0** | 1 | 38,473 → 526 | 109 / 1,476 |
| 2026-11-23 | yes | 6.04% → 4.35% | 99 | **0** | 1 | 67,741 → 661 | 42 / 1,292 |

In short:

- Arm D cuts reverse-path speed-of-light failures by about 28%.
- It never moves an address onto an RTT-refuted location.
- It removes about 98% of the forward hops that sat on a refuted location. The
  remainder belongs to the one or two addresses that are refuted in both arms.

## Cases read by hand

**Rejected by the rules (ambiguous codes and address pools):**

- VSNL `<ip>.ill-bgl.static…` → Baglung, Nepal (it means Bangalore).
- VSNL `static-mumbai` names that answer in 0.9 ms from Chennai.
- MTS `nur`/`tum` → Afghanistan and Sweden.
- eBay `slc1` → Mendocino, CA.
- RoEduNet `nat` → Paris.
- lewtelnet `wem` → Stoke-on-Trent, UK.
- Liberty Global `hu-bud…` → Budapest, for a router 0.9 ms from Frankfurt.

**Rejected by the facility RTT check:**

- `he.net` `fmt1` → San Mateo, for a router 34.5 ms from Stavanger.
- Zayo `slc2` → Salt Lake City.
- GTT `cr4-min1` → Minneapolis, for a router 1.0 ms from Miami.

**Kept:**

- Seacom Marseille and Cape Town, and Cogent Marseille, on a facility match.
- Many small agreeing moves, e.g. GTT Seattle and Cogent Newark.

**The Dublin case (2026-11-19).** 5 of 22 sampled culprit changes trace to one
router, `xe0-0-6-0.edge1-cwt.un.hea.net`, which carries 301K hop observations on
`dub01` paths:

- Arm A placed it in Bradford, UK, from an old HOIHO row in the frozen table
  that was never validated.
- Arm D places it in Dublin, consistent with its `cwt` neighbours answering in
  0.2 ms from `dub01`.
- The false UK–Ireland segment in arm A produced "HEANET–HEANET (weak)" blames.

## Refinement 2: hostname operator's facilities (arm E, 2026-11-19)

The facility check also accepts the hostname's *operator*: the AS that originates
most addresses under the registered domain that day (`_domain_operator`, kept at
>= 20 addresses and >= 60% share). Inferred operators are correct for the large
transit networks (level3.net → 3356, cogentco.com → 174, gtt.net → 3257,
zayo.com → 6461, he.net → 6939).

Measured effect against D: 3 forward addresses changed, 0 regressions, reverse
speed-of-light failures unchanged at 4.28%, same cost. The motivating cases do
not flip yet, for two data reasons:

- **Legacy HOIHO rows.** The rows behind them come from the pre-June table and
  have no `place`/`cc` (only coordinates), or use `City-ST-CC`. The facility
  check matches on HOIHO's city name, so it cannot use them; Cogent `mrs01` and
  `lon01` stay at IPinfo's Djibouti / Dar es Salaam. The refresh only looks up
  hostnames that are *not* already in the table, so these rows are never
  replaced.
- **`hermes.as_metadata` is stale.** The newest snapshot is 2026-07-01, and
  AS3356 has no facilities in it, so no Level3 case can pass.

The code stays in: it is cost-neutral and starts working once the legacy rows
are re-looked-up and `as_metadata` is refreshed.

## Known gaps

- Interfaces numbered from a *customer's* address space are checked against the
  customer's AS, so genuine HOIHO corrections there fall back to IPinfo:
  Level3 `djibouti-te.edge1.milan1`, Cogent `bue01`, GTT `ank2`.
- Reverse-path hop membership changes for about 38 addresses per date. The
  mechanism has not been traced.
- HOIHO's rule set is dated 2024-08.
- Step 04 costs about 5% more per date (+27–28 GiB).
- The first production run will look up about 2.6M hostnames (about 10 min).

## Rollout: forward-only, no backfill

Decided 2026-11-28: the change applies from its first production run onward, and
past partitions are **not** rewritten. A backfill since 2026-08-01 would have cost
about 94 TiB (step 04–07 at ~0.78 TiB per date), for a change that moves the
blamed organisation for 3–7% of keys.

Consequences for anyone comparing across the switch date:

- Hop `geo_source` marks the regime:
  - before the switch, HOIHO hops say `hoiho` (unvalidated rows from the frozen
    table; coordinate-less matches mislabelled too);
  - after it, they say `hoiho_agree`, `hoiho_facility` or `hoiho_only`.
- Expect a step in reverse-path speed-of-light failures (about −28%) and in the
  share of forward hops on RTT-refuted locations (about −98%) at the switch date.
  It is a method change, not a network event.
- First production run: switch date **TBD at deploy** (record it here). It
  performs the one-time HOIHO lookup of about 2.6M hostnames into
  `hermes.hoiho_lookups` / `hermes.geolocation`.

## Reproducing

1. Build images for arm A (old step 04) and arm D (#84) on `hermes-ec2`.
2. Snapshot a HOIHO-refreshed `hermes_staging.geolocation`.
3. Run `scripts/validation/hoiho/run_ab_dates.sh`. It costs about 1.9 TiB per
   date and refuses to start a stage within 2 h of, or during, the 15:00 UTC nightly.
4. Run `scripts/validation/hoiho/build_evidence_tables.py` (about 224 GiB for
   four dates).
5. Run `scripts/validation/hoiho/report_evidence.py` (a few MiB).

## Retained evidence (`mlab-collaboration.hermes_staging`)

- `hoiho_ev_rows`, `hoiho_ev_hop_summary`, `hoiho_ev_changed_addr` (every
  location per arm, with its verdict) and `hoiho_ev_site_rtt`: about 100 MiB in
  total.
- The small per-date copies: `events_explained_daily_*`, `correlation_*`,
  `temporal_*`.
- Full step 04 copies for **2026-11-19 only**
  (`events_with_as_and_geoloc_abd_20261119_{A,D}`,
  `transient_events_union_abd_20261119_r1`), about 240 GiB, kept until #84 is
  reviewed. The full copies for the other three dates were dropped after the
  compact tables were verified to reproduce every figure above.
