# MergeAgain

**Generate adversarial data arrival histories for dbt incremental models, execute the real adapter materializations, determine whether the final table matches a full rebuild, and minimize failing histories.**

MergeAgain turns one small source dataset into out-of-order, equal-timestamp, duplicate, corrected, key-changing and deleting arrival histories. Each history is replayed batch by batch through real `dbt-core` + `dbt-duckdb` incremental materializations in disposable DuckDB databases. After every batch the incremental relation is compared with a fresh full-rebuild twin of the same model SQL. The first divergence is recorded, and failing histories are reduced with delta debugging (`ddmin`) or greedy 1-minimal reduction into small replayable YAML fixtures plus SQL difference queries, JUnit, JSON/CSV and Markdown reports.

## Snapshot (v0.1.0)

Checked-in evidence was generated on 2026-12-27 with Python 3.12, `dbt-core==1.12.8`, `dbt-duckdb==1.12.0` and `duckdb==2.0.1`:

| Result | Value | Evidence |
|---|---|---|
| Fixtures | 40 (20 deliberately defective, 20 equivalent controls) | [`fixtures/`](fixtures) |
| Defective fixtures detected | **20 / 20** | [`reports/summary.md`](reports/summary.md) |
| Equivalent controls clean | **20 / 20** on all configured histories | [`reports/summary.md`](reports/summary.md) |
| Configured histories executed | 100 | [`reports/corpus_results.json`](reports/corpus_results.json) |
| Failure patterns covered | 13 distinct patterns across 20 defective fixtures | [`reports/summary.md`](reports/summary.md) |
| Failing histories minimized | 20 / 20; **79 → 40 batches** and **112 → 41 operations** | [`reports/summary.md`](reports/summary.md) |
| Unique minimized-history oracle evaluations | 82 (in addition to the 100 configured histories) | [`reports/corpus_results.json`](reports/corpus_results.json) |
| Minimal exports | 20 replayable YAML fixtures + 20 SQL difference files | [`reports/fixtures/`](reports/fixtures), [`reports/differences/`](reports/differences) |
| Adapter behavior probes | 6 real dbt-duckdb edge-case probes recorded | [`reports/adapter_behavior.json`](reports/adapter_behavior.json) |
| Test suite | 38 pytest tests: 29 offline + 9 live real-dbt tests, 0 skips | [`tests/`](tests) |
| Runtime (local) | Offline suite < 1 s; live suite ~1–1.5 min; cold full corpus with 2 workers measured separately in [`reports/findings.md`](reports/findings.md) | this release |

All generated report numbers above come from code; [`reports/findings.md`](reports/findings.md) is the narrative interpretation.

## The gap this targets

dbt native unit tests exercise the rows supplied to a model, not the table produced after incremental materialization. dbt issue [#8664](https://github.com/dbt-labs/dbt/issues/8664) ("Ability to test the incremental behavior of models after merge/insert/append/etc has occurred", opened 2023-09-18, still open when checked via the GitHub API on 2026-12-27) requests that capability. Adjacent prior art exists:

- [dbt-flow](https://github.com/WillianFuks/dbt-flow) — integration testing for dbt with mocked inputs and custom materializations.
- [dbt-audit-helper-ext incremental validation](https://github.com/infinitelambda/dbt-audit-helper-ext/blob/main/docs/validation-incremental-load.md) — compares consecutive historical snapshots and legacy tables.
- A [2025 dbt Discourse request](https://discourse.getdbt.com/t/dbt-tests-compare-incrimental-vs-a-full-rebuild-of-said-model/20179) asks how to compare incremental results with a full rebuild without maintaining duplicate SQL.

**MergeAgain's wedge:** automatically generate multiple arrival histories from one small source dataset, execute the real adapter materialization, compare final table contents against a fresh full rebuild of the same model, and automatically shrink each failing history. It does not require a second transformation script, and it does not replace snapshot/audit tooling or dbt unit tests.

No exhaustive novelty search was performed; see [Prior art and honesty](#prior-art-and-honesty).

## Quick start

Requirements: Python 3.11–3.13 (CI and local runs use 3.12) and [uv](https://docs.astral.sh/uv/). No dbt Hub packages, cloud services, credentials or network access are needed after installation.

```bash
uv sync --frozen --extra dev

# Validate all 40 fixtures and generate every configured history (no dbt run)
uv run mergeagain validate fixtures

# Inspect a generated history
uv run mergeagain generate fixtures/d01_strict_watermark_delete_insert.yaml

# Run one fixture against real dbt, minimize a failure, print diagnostics
uv run mergeagain check fixtures/d01_strict_watermark_delete_insert.yaml --runtime-dir .runtime

# Run the whole corpus and write reports
uv run mergeagain corpus fixtures --out reports --runtime-dir .runtime --workers 2

# Tests
uv run pytest -m "not live" -q   # offline, < 1 s
uv run pytest -m live -q          # real dbt-core + dbt-duckdb materializations
uv run ruff check .
```

Regenerate checked-in evidence deterministically:

```bash
uv run python experiments/run_corpus.py           # reports/*, uses warm cache under .runtime/
uv run python experiments/run_corpus.py --no-cache  # clean from-scratch run
uv run python experiments/run_adapter_probe.py    # reports/adapter_behavior.json
```

Completed scenario results are cached under `.runtime/cache/` keyed by fixture fingerprint (SQL, dataset, strategy, contract), canonical history content and pinned engine versions. Unfinished runs resume from completed scenarios; disposable working databases live under `.runtime/scenarios/` and are deleted after each scenario. Both directories are git-ignored. Pass `--no-cache` to bypass the cache.

## CLI

| Command | Purpose |
|---|---|
| `mergeagain validate PATH...` | Parse fixture YAML, enforce equivalence-contract rules and generate every configured history without dbt. Exit 1 on errors. |
| `mergeagain generate FIXTURE [--index N] [--format json\|yaml] [--out FILE]` | Print or export a deterministic history. `--out` writes a fixture YAML with an explicit `history` block that round-trips through `validate`/`check`. |
| `mergeagain check PATH... [--runtime-dir DIR] [--no-minimize] [--no-cache] [--algorithm ddmin\|greedy] [--workers N] [--json]` | Execute histories with real dbt, minimize failing histories and print per-fixture diagnostics. Exit 1 if any expectation is not met (undetected defective fixture or diverging control). |
| `mergeagain corpus PATH... [--out DIR] [--runtime-dir DIR] [--workers N] [--no-minimize] [--no-cache] [--algorithm ddmin\|greedy]` | Run fixtures and write `corpus_results.json`, `results.csv`, `junit.xml`, `summary.md`, `fixtures/*.minimal.yaml` and `differences/*.difference.sql`. Exit 1 if expectations are not met. |

`--workers 2` runs scenarios in two worker processes; each DuckDB database is configured with `threads=1` and `memory_limit='1GB'`, staying within the two-thread / ~2 GB envelope. Default is one worker.

## Fixture format

A fixture is a self-contained YAML file (see [`fixtures/`](fixtures)). It describes one dbt incremental model, its small source dataset, one or more history generators, the materialization strategy and an explicit equivalence contract:

```yaml
id: d01_strict_watermark_delete_insert
title: Strict event-time watermark drops a late event (delete+insert)
kind: defective                 # defective | control
failure_pattern: late_arrival_missed
strategy: delete+insert         # append | delete+insert | merge
unique_key: [customer_id]       # optional list; null allowed (see adapter notes)
equivalence:
  mode: exact                   # exact | keyed
  key: [customer_id]
  retention: none               # none | declared_history
dataset:
  columns: [...]
  key: [id]                     # source row key for upsert/delete
  rows: [...]
histories:
  - {generator: late_arrival, seed: 1, batches: 4}
model: |
  {% if is_incremental() %}
  ...
  {% else %}
  ...
  {% endif %}
```

The harness creates a `raw_events` table from `dataset.columns` plus a harness-owned `_ingest_seq INTEGER` column (1-based arrival batch number). Models reference `raw_events` and `{{ this }}`. Config headers (`materialized='incremental'`, `incremental_strategy`, `unique_key`, optional `post_hook`) are rendered by MergeAgain from fixture fields; model SQL must not declare its own `config()`.

### History generators

All generators are deterministic for a given fixture, seed and parameter mapping. Batch 1 is the initial source load; later batches deliver upserts (replacing the row with the same source key) or physical deletes. Every batch is atomic from dbt's point of view: source changes are applied, then one `dbt run` materializes both models.

| Generator | What it delivers |
|---|---|
| `chronological` | Rows sorted by `time_column` (default `event_time`) and source key, split into even contiguous batches. |
| `late_arrival` | Removes the earliest row from the initial batch and delivers it in the final batch, after strictly later timestamps. |
| `equal_timestamps` | Splits a timestamp tie across a batch boundary (synthesizing a split if the natural chunking has no boundary tie). |
| `duplicate_batch` | Replays all upserts of an earlier batch as a later batch (`params.replay_batch`, default 1). |
| `correction` | Final batch upserts one row with modified numeric `value_columns` and `correction_time` of `same`, `later` or `earlier`. |
| `key_change` | Final batch moves one row's `group_column` to a new value (default `max+1`) with optional `time_shift`. |
| `soft_delete` | Final batch upserts one row with `is_deleted = true` and a later timestamp. |
| `hard_delete` | Final batch physically deletes one row from `raw_events`. |
| `mixed` | Deterministic seeded composition: chronological base, a late re-delivery, a duplicate replay, a correction, and optionally a grouping-key change (`batches >= 3`). |

An exported report fixture uses an explicit `history.batches[].ops` block instead of generator specs; `validate` type-coerces and checks it against the dataset just like generated histories.

## Equivalence contracts

Every fixture must declare an `equivalence` contract or validation fails.

- `mode: exact` compares row multisets over all columns (duplicates matter).
- `mode: keyed` requires `key`. It checks key multiplicity first (duplicate keys fail even when both sides have the same rows), then key presence and values of all non-ignored columns.
- `ignore_columns` is only allowed with `mode: keyed` and requires a non-empty `justification`.
- `retention: declared_history` is required when `history_retaining: true`; it in turn requires `mode: keyed`, a non-empty `justification`, and is rejected without `history_retaining: true`. This forces models that intentionally retain history to state exactly which columns are exempt and why.

Example: [`fixtures/ctrl_history_retaining_first_seen.yaml`](fixtures/ctrl_history_retaining_first_seen.yaml) retains `first_seen_seq` from the first ingestion batch while recomputing business totals. Under the declared contract (`keyed` by `customer_id`, ignoring `first_seen_seq`) it is equivalent; a live test shows the same history fails under a strict contract without the ignored column.

## Supported strategies and DuckDB / dbt-duckdb behavior

All three strategies run through the real adapter: `append`, `delete+insert` and `merge`. `unique_key` accepts a single column or a list (composite keys are exercised by `ctrl_daily_grain_composite_key_delete_insert`).

Behavior observed on `dbt-duckdb 1.12.0` + `duckdb 2.0.1` (recorded with compiled SQL in [`reports/adapter_behavior.json`](reports/adapter_behavior.json), reproduced by a live test):

- **`merge` without `unique_key` does not raise in this adapter version.** It compiles to `MERGE INTO ... ON (FALSE) WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT ...`, which never matches an existing row and therefore behaves like an append. This contradicts the common assumption that dbt requires a unique key for merge. Fixtures/controls in this repository still declare `unique_key` for merge and delete+insert except the deliberate defect `d19_missing_unique_key_delete_insert`.
- **`delete+insert` without `unique_key` compiles to a plain `INSERT ... SELECT`** (no delete), so every incremental run appends duplicates.
- **`merge` with duplicate `unique_key` values in one incoming batch is not rejected.** Two source rows for a new key are both inserted (duplicate keys appear in the target). Two source rows matching an existing target row silently update it with one of the two source rows; no error is raised. Models must dedupe batches themselves.
- **`delete+insert` with duplicate keys in one incoming batch** deletes matching target rows and inserts both incoming rows, producing duplicate keys.
- **Composite `unique_key`** renders an `ON (a = a AND b = b)` predicate and works as expected.
- These are version-specific empirical observations, not maintainer-confirmed defects. They are documented as adapter behavior on the pinned versions; no upstream issue was filed.

For hard deletes or grouping-key changes, `delete+insert`/`merge` only touch keys present in the incoming batch. Equivalent controls that handle those histories either recompute all groups and remove stale keys with an incremental-only `post_hook`, or model row-level events keyed by row id.

## Corpus

[`fixtures/`](fixtures) contains 20 deliberately defective fixtures and 20 equivalent controls, all original Apache-2.0 fixtures written for this project. They are synthetic and curated, not extracted from external dbt projects. Each configured history in a control must stay equivalent across every batch; a defective fixture counts as detected if any configured history diverges.

Defective failure patterns: strict event-time watermark misses late rows (3 fixtures across append/delete+insert/merge), inclusive watermark boundary duplication (2), duplicate-batch replay not idempotent (1), anti-join ignoring corrections (2), batch-scoped aggregate overwrite (2), ignored hard deletes (2), stale soft-deleted rows/groups (2), grouping-key change leaving stale aggregates (2), merge duplicate source keys (1), unique key coarser than output grain (1), missing unique_key on delete+insert (1), late correction under a strict watermark (1).

See [`reports/summary.md`](reports/summary.md) for the generated per-fixture table and [`reports/findings.md`](reports/findings.md) for interpretation.

## Metrics and report formats

- **Row multiset / key multiplicity / values:** each batch's comparison emits `equal`, a signature (`missing_rows`, `extra_rows`, `row_mismatch`, `duplicate_keys`, `changed_values`, `key_mismatch`, `execution_error`, `schema_mismatch`) and sampled differing rows.
- **First divergence batch:** batches are 1-based, batch 1 is the initial load. Execution stops at the first divergent batch (or model execution error). A dbt execution error at a batch is recorded as an `execution_error` divergence.
- **Minimization:** batch-level and operation-level delta debugging (`ddmin`) by default, or greedy 1-minimal reduction (`--algorithm greedy`). The oracle asks whether a candidate history still diverges (from the first divergent batch onward) while retaining at least two non-empty batches, so the minimal reproduction still exercises an incremental run after the initial load. Oracle answers are memoized; `oracle_unique_evaluations` counts actual distinct histories evaluated.
- **Exports (`mergeagain corpus`):**
  - `corpus_results.json` — schema version, engine versions, summary, full per-fixture results including minimal histories and divergence details. No timestamps or durations.
  - `results.csv` — one row per fixture with detection, divergence, minimization and oracle counts.
  - `junit.xml` — one test case per fixture; failures indicate unmet expectations (defective not detected, or control diverged).
  - `summary.md` — generated tables of totals, defective fixtures, controls, patterns, strategies and minimal divergence signatures.
  - `fixtures/<id>.minimal.yaml` — replayable minimal-history fixture (same schema plus `observed` context); passes `mergeagain validate` and reproduces the divergence when checked.
  - `differences/<id>.difference.sql` — DuckDB diagnostic query comparing `main."<id>"` (incremental) and `main."<id>__full"` (full-rebuild twin), with observed differences in header comments. Exact contracts use `EXCEPT ALL`; keyed contracts use duplicate-key checks plus a `FULL OUTER JOIN` with `IS DISTINCT FROM`.

Reports are deterministic: no wall-clock fields, sorted fixture order and canonical JSON, and cache-independent observed-key ordering. Re-running with a warm cache produces byte-identical reports (covered by a live test).

## Success / kill criteria status

| Proposal criterion | Status | Honest detail |
|---|---|---|
| Detect ≥ 18 of 20 deliberately defective incremental models | **Met on the curated corpus: 20/20** | Fixtures were authored alongside the tool; this measures detection power on designed defects, not recall on external real-world models. |
| Zero discrepancies across 20 equivalent control models | **Met on configured histories: 20/20** | Controls are original and finite (100 histories total). They are not a proof of correctness for arbitrary histories or models. |
| Reproduce three distinct failure patterns in public model implementations or documented real-world examples | **Not met via external public model repositories** | No external dbt repository was cloned or executed in this release. The corpus encodes failure patterns known from documented incremental-model pitfalls (strict event-time watermarks, inclusive boundary filters, duplicate replay, stale groups), and the adapter probe empirically documents dbt-duckdb-specific behavior on the pinned versions. These are curated reproductions, not newly discovered defects in external projects. |
| Complete a small PR suite in under five minutes | **Met** | Offline tests < 1 s; live pytest suite (9 tests, real dbt runs) ~1–1.5 min locally; a 4-fixture CLI corpus smoke test is part of the live suite. Full 40-fixture cold corpus runtime is reported in [`reports/findings.md`](reports/findings.md). |
| Kill: >20% of eligible models need substantial rewriting | Not triggered inside fixture scope | Fixture models are small self-contained SQL bodies; no external model adaptation was attempted. |
| Kill: maintained competitor already does generated histories + real materialization + automatic reduction | Not observed in bounded prior-art check | Bounded search only; see prior art above. dbt native post-materialization testing remains open in #8664. |

## Prior art and honesty

MergeAgain builds on well-established ideas: incremental testing, snapshot auditing, differential testing against a full rebuild, and delta debugging (Zeller's `ddmin`). Its defensible contribution is the combination of **automated adversarial history generation + real dbt adapter materialization in disposable DuckDB databases + per-batch equivalence checking under an explicit contract + automatic counterexample minimization and export**.

This repository does **not** claim worldwide novelty, does **not** claim that the external failure patterns are new discoveries, and did **not** file any upstream issues. `dbt-flow`, `dbt-audit-helper-ext` and the dbt Discourse request are cited from the proposal and only their existence was spot-checked (GitHub API); their capabilities were not benchmarked head-to-head. Reports describe synthetic fixtures; findings about `dbt-duckdb` behavior are labeled as version-specific empirical observations, not maintainer-confirmed bugs.

## Limitations

- **Synthetic curated corpus:** all 40 fixtures and their datasets are original and intentionally small. There is no external public-model reproduction in v0.1.0, and the corpus was authored with knowledge of the intended defects, so 20/20 is an upper bound on designed-defect detection, not an unbiased estimate of real-world recall.
- **DuckDB only, single adapter version:** behavior is pinned to `dbt-core==1.12.8`, `dbt-duckdb==1.12.0`, `duckdb==2.0.1`. Merge/delete+insert edge cases (notably missing `unique_key`) may differ in other adapters or releases.
- **Twin table reference:** the full rebuild is a table model with the same SELECT body rendered with `is_incremental() == False`. Tests verify it matches `dbt run --full-refresh` of the incremental model for two controls, but the per-batch twin is not itself a `--full-refresh` of the incremental relation, and `post_hook` cleanup runs only on the incremental model.
- **Simple source model:** one `raw_events` table per scenario; no joins, ephemeral models, seeds, snapshots, macros, multi-source models, schema changes or dbt packages. Source operations are row upserts by primary key and physical deletes; `_ingest_seq` is synthetic harness metadata.
- **History/reference semantics:** the full rebuild is computed from the current source snapshot after each batch. Source upserts collapse multiple updates of the same source key within a batch, so stale-version replays that are not visible in current source state cannot be represented. Hard deletes require explicit model handling (cleanup or tombstones), and the corpus models that.
- **Minimization oracle:** reduction preserves divergence (at least two non-empty batches), not the exact divergence signature, batch ordinal or first-divergence kind of the original history. Minimization uses real dbt runs and dominates runtime.
- **Performance:** each scenario batch invokes dbt in-process (~0.85–1.0 s per invocation locally), so full-corpus cold runs take minutes; the live pytest suite is a curated subset plus full 40-fixture reports are regenerated by script.
- **Contract expressiveness:** contracts support exact row multisets, keyed uniqueness/value equality and ignored columns with justification; there is no tolerance, custom SQL predicate, approximate comparison or multi-table contract.
- **No PyPI publication:** installation is from source/uv lock; the proposal's PyPI distribution is future work.

## Repository layout

```
src/mergeagain/      package (models, history generators, comparator, dbt executor, minimizer, runner, reports, adapter probe, CLI)
fixtures/            40 checked-in fixture YAML files (20 defective + 20 controls)
tests/               29 offline tests + 9 live real-dbt tests (marker: live)
experiments/         deterministic report regeneration scripts
reports/             checked-in generated evidence (JSON/CSV/JUnit/Markdown/minimal YAML/SQL differences + adapter probe)
reports/findings.md  narrative findings, prior art, limitations
docs/methodology.md  methodology, architecture, threats to validity
examples/            example GitHub Actions workflow for using MergeAgain in a dbt repository
.github/workflows/   CI: offline unit job + live real-dbt job on ubuntu-latest
```

## License

Apache-2.0. All original code and fixtures are released under Apache-2.0; third-party dependencies retain their own licenses.
