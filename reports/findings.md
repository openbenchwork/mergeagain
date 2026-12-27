# MergeAgain findings (v0.1.0)

**Date:** 2026-12-27
**Engine:** Python 3.12, `dbt-core==1.12.8`, `dbt-duckdb==1.12.0`, `duckdb==2.0.1`, `mergeagain==0.1.0`
**Evidence:** generated reports in this directory — [`summary.md`](summary.md), [`corpus_results.json`](corpus_results.json), [`results.csv`](results.csv), [`junit.xml`](junit.xml), [`adapter_behavior.json`](adapter_behavior.json), [`fixtures/`](fixtures), [`differences/`](differences). All numbers below are read from those generated files; none were hand-edited.

## Headline results

| Measure | Result |
|---|---|
| Fixtures in corpus | 40 (20 deliberately defective, 20 equivalent controls) |
| Defective fixtures detected | **20 / 20** |
| Equivalent controls clean on all configured histories | **20 / 20** (100 configured histories, all batches equal) |
| Expectations met | **40 / 40** |
| Distinct failure patterns in defective fixtures | 13 |
| Failing histories minimized | 20 / 20 |
| Reduction | **79 → 40 batches**, **112 → 41 operations** |
| Unique minimized-history evaluations | 82 (plus the 100 configured-history runs) |
| Adapter probe cases | 6 / 6 executed successfully, behavior recorded |
| Tests | 38 (29 offline + 9 live), 0 skips; CI `unit` and `live` jobs green |

The generator/harness found every intended defect and kept every control equivalent under real dbt materialization. This is a **curated-fixture result**: all 40 fixtures are original synthetic models written alongside the tool, not external production models. See "What was not run" below.

## What the failures look like

The 20 defective fixtures cover 13 failure patterns. Minimal reproductions collapse almost universally to two batches and two operations (one initial-load row, one incremental batch row), except `d17_merge_duplicate_source_keys`, which needs three operations to place two rows with the same `customer_id` in one batch.

Representative minimal diagnostic (`d01_strict_watermark_delete_insert`, from [`fixtures/d01_strict_watermark_delete_insert.minimal.yaml`](fixtures/d01_strict_watermark_delete_insert.minimal.yaml)):

```text
Model       d01_strict_watermark_delete_insert
Strategy    delete+insert (unique_key customer_id)
Contract    exact
Failure     missing_rows — full rebuild has customer 1 total 10 (2024-01-01), incremental does not
Divergence  batch 2

Minimal history
  Batch 1   upsert id=2 customer=2 amount=20 event_time=2024-01-02 10:00
  Batch 2   upsert id=1 customer=1 amount=10 event_time=2024-01-01 10:00

Incremental result   customer 2 only (customer 1 dropped by event_time > max(latest_event_time))
Full rebuild         customer 1 (10, 2024-01-01), customer 2 (20, 2024-01-02)
```

At batch 2, the running aggregate filters `raw_events` with `event_time > (select max(latest_event_time) from this)=2024-01-02`; the newly arrived row has `2024-01-01`, so it is skipped, while a full rebuild over current source state includes it. The minimizer kept one seed row for the watermark and one late row.

### Patterns and divergence signatures

| Failure pattern | Fixtures | Strategies | Minimal signature(s) |
|---|---|---|---|
| `late_arrival_missed` | 3 | delete+insert, merge, append | `missing_rows` |
| `late_correction_missed` | 1 | merge | `missing_rows` |
| `boundary_duplication` | 2 | append | `extra_rows` |
| `duplicate_replay_not_idempotent` | 1 | append | `extra_rows` |
| `correction_ignored` | 2 | merge, append | `row_mismatch` |
| `batch_scoped_aggregate_overwrite` | 2 | delete+insert, merge | `row_mismatch` |
| `hard_delete_ignored` | 2 | merge, delete+insert | `extra_rows` |
| `soft_delete_stale_row` | 1 | append | `extra_rows` |
| `soft_delete_stale_group` | 1 | delete+insert | `extra_rows` |
| `grouping_key_stale_group` | 2 | delete+insert, merge | `extra_rows` |
| `merge_duplicate_key_source` | 1 | merge | `duplicate_keys` |
| `wrong_unique_key_grain` | 1 | delete+insert | `missing_rows` |
| `missing_unique_key_appends` | 1 | delete+insert | `extra_rows` |

Across minimized histories the comparison signatures are: `extra_rows` 10, `missing_rows` 5, `row_mismatch` 4, `duplicate_keys` 1. The signatures differ from the original-history signatures for `d15`/`d16` because minimization preserves divergence rather than failure class: removing rows leaves a stale old-group aggregate as an extra row instead of the original changed-row pair.

Strategy coverage (all defective detected, all controls clean):

| Strategy | Fixtures | Defective detected | Controls clean |
|---|---|---|---|
| `append` | 9 | 6 / 6 | 3 / 3 |
| `delete+insert` | 15 | 7 / 7 | 8 / 8 |
| `merge` | 16 | 7 / 7 | 9 / 9 |

### Minimization observations

- Every failing fixture reduced to 2 batches. Operation counts dropped from 5–7 to 2 (or 6 → 3 for `d17`).
- `ddmin` on `d06_replay_append_no_dedupe` required the most unique oracle evaluations (8) and 23 oracle calls; it had to retain both the original delivery of a row and its replay in a later batch while removing unrelated rows. Most other fixtures needed 3–4 unique evaluations (12–15 calls including cached repeats).
- Memoization matters: summed oracle calls were 268 for 82 unique dbt history evaluations (sum across rows in `summary.md`; see `oracle_calls` vs `oracle_unique_evaluations` in `corpus_results.json`).
- The batch-level phase removes empty arrival batches only via normalization; the incremental-failure requirement (at least two non-empty batches) prevents a "minimal" reproduction that never executes the incremental branch.
- Greedy minimization on `d04_inclusive_watermark_append` reaches the same 2-batch / 2-operation result in a live test.

## Adapter behavior findings (dbt-duckdb 1.12.0 + DuckDB 2.0.1)

These come from [`adapter_behavior.json`](adapter_behavior.json), produced by `experiments/run_adapter_probe.py` and asserted in a live test. They are **version-specific empirical observations, not maintainer-confirmed defects**; no upstream issue was filed.

1. **`merge` without `unique_key` is silently degraded, not rejected.** Compiled SQL is `MERGE INTO ... ON (FALSE) WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT ...`. Because the match condition is constant false, every incoming row takes the insert path and existing rows are never updated. This differs from the usual expectation that dbt requires `unique_key` for merge strategies.
2. **`delete+insert` without `unique_key` compiles to a plain `INSERT ... SELECT`** with no delete step. The target grows by duplicates on every run. Fixture `d19_missing_unique_key_delete_insert` demonstrates the resulting divergence; the full-recompute controls declare keys.
3. **`merge` does not enforce uniqueness of the incoming batch.** With two source rows sharing a new `customer_id`, both are inserted and the target ends with duplicate keys. With two source rows matching an existing target row, no error is raised and one of the two source rows silently wins the update (probe observed the first source row; DuckDB does not guarantee which). Fixture `d17_merge_duplicate_source_keys` exhibits the new-key duplicate path; `keyed` comparison reports `duplicate_keys`.
4. **`delete+insert` with duplicate source keys** deletes the matching target key and inserts both incoming rows, leaving duplicate keys in the target.
5. **Composite `unique_key` works** and renders `ON (a = a AND b = b)`; `ctrl_daily_grain_composite_key_delete_insert` stays equivalent over four histories.

Other patterns are model-side, not adapter-side: strict and inclusive event-time watermarks, batch-scoped aggregates, anti-join corrections, ignored deletes, stale aggregates after grouping-key changes, and unique keys coarser than the output grain.

## Prior art status

- **dbt issue #8664** ("Ability to test the incremental behavior of models after merge/insert/append/etc has occurred") was opened 2023-09-18 and is open when checked through the GitHub API on 2026-12-27. dbt native unit tests still document testing rows supplied to a materialization rather than the post-merge table.
- **dbt-flow** (`WillianFuks/dbt-flow`) and **dbt-audit-helper-ext** (`infinitelambda/dbt-audit-helper-ext`) exist and address adjacent integration/audit needs; only repository existence/description was checked, not benchmarked. The 2025 dbt Discourse thread describes maintaining a second transformation to compare incremental results with a full rebuild.
- **MergeAgain's bounded contribution:** generating multiple deterministic arrival histories from one small source dataset, executing the real adapter materialization in disposable DuckDB databases, comparing each batch to a same-SQL full-rebuild twin under an explicit contract, and automatically minimizing failing histories into replayable fixtures and diagnostic SQL.
- **Novelty search is bounded**, not exhaustive. No claim is made that no competitor exists.

## Success and kill criteria (honest evaluation)

| Proposal criterion | Outcome |
|---|---|
| Detect ≥ 18 of 20 deliberately defective models | **Met on curated corpus: 20/20.** Not evidence of 90%+ recall on external models. |
| Zero discrepancies across 20 equivalent controls | **Met: 20/20** across 100 configured histories. Finite-history evidence, not proof. |
| Reproduce three distinct failure patterns in public model implementations or documented real-world examples | **Not met as external reproduction.** No public model repository was cloned/adapted/executed. The corpus reproduces 13 curated/documented failure patterns, and the probe documents three adapter-level behaviors (missing unique_key merge/delete+insert, duplicate merge source keys), but these are not external public-model defects. |
| Complete a small PR suite in under five minutes | **Met.** Offline suite 29 tests in <1 s; live suite 9 tests with real dbt runs in ~1.5 min locally; the live suite includes a 4-fixture CLI corpus run producing all report formats. |
| Kill: >20% of otherwise eligible models need substantial rewriting | Not triggered in scope; no external corpus adaptation was attempted. |
| Kill: maintained competitor already provides generated histories + materialization execution + automatic reduction | Not found in the bounded search; not ruled out. |
| Kill: no externally relevant failure after 50 eligible models | Not applicable: external model sweep was not run. |

## What was run and what was not

**Run (real, local, checked in):**

- 40 fixtures, 100 configured histories, all batches until divergence/equivalence: real `dbt run` invocations through `dbt-core 1.12.8` + `dbt-duckdb 1.12.0` against DuckDB 2.0.1, one disposable database per scenario.
- Minimization of all 20 failing histories via `ddmin` (82 additional unique history evaluations), with exported minimal YAML fixtures re-validated (all 20 minimal fixtures pass `mergeagain validate`; the live corpus smoke test reloads and re-checks exported minimal fixtures against the execution cache, and a manual CLI replay of `d01` reproduced its batch-2 divergence).
- 6 adapter probe scenarios, each run twice (initial load + incremental batch) through real dbt.
- Reference check: `dbt run --full-refresh` of two control models compared with their twin tables after a full history (live test).
- Declared-history control: business columns equivalent under `keyed` with `ignore_columns: [first_seen_seq]`; the same history diverges under a strict contract without the ignored column (live test).
- Offline unit suite for history generation, comparison, contract validation, minimization with fake oracles, corpus/report generation, fixture validation and CLI.
- Clean-room corpus rerun with `--no-cache` and two workers (fresh `.runtime/`, no cache): **4 min 1.5 s wall time** (241.5 s; run locally while the live test suite was also executing), producing outputs byte-identical to the checked-in `reports/` files.

**Not run / not included:**

- No external public dbt projects were cloned, adapted or executed; there is no survey of real-world models in this release.
- No adapters other than DuckDB; no dbt Cloud/BigQuery/Snowflake/Postgres behavior.
- No joins, seeds, snapshots, ephemeral models, macros, schema evolution, multi-source models or mocks.
- No upstream issues/PRs filed; no PyPI publication; no head-to-head benchmark against dbt-flow or dbt-audit-helper-ext.
- No randomized/unbiased estimate of false positives on controls beyond the 20 curated control fixtures.

## Limitations

- **Curated corpus bias:** fixtures were written with the defects in mind; 20/20 is designed-defect detection, not an unbiased real-world recall estimate.
- **Reference semantics:** the full rebuild is a same-SQL twin table, not an independent specification. If the non-incremental branch encodes the same misunderstanding, equivalence testing will not catch it. The twin was cross-checked against `--full-refresh` only for two controls.
- **Source snapshot model:** `raw_events` stores current state keyed by `dataset.key`; re-upserts within a batch collapse to the latest values, so version histories not visible in current source state cannot be represented. Hard deletes require explicit cleanup/tombstone handling.
- **DuckDB / adapter-specific:** missing-unique-key and duplicate-key behaviors are empirical observations on pinned versions and may differ elsewhere or change in future releases.
- **Minimization oracle:** preserves divergence, not the exact failure signature, first-divergence batch number or pattern; real dbt runs dominate cost.
- **Performance:** one in-process dbt invocation per scenario batch (~0.85–1.0 s locally); full corpus runs are multi-minute cold, and the checked-in reports rely on deterministic caching for fast regeneration.
- **Prior art:** bounded search only; repository existence spot-checked, not tool behavior compared.

## Reproduction

```bash
uv sync --frozen --extra dev
uv run pytest -m "not live" -q
uv run pytest -m live -q
uv run python experiments/run_corpus.py --workers 2 --no-cache
uv run python experiments/run_adapter_probe.py
```

The cold run above regenerates every file in `reports/` (except this narrative `findings.md` and the generated `adapter_behavior.json` from the probe command) deterministically.
