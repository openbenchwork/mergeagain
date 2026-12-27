# MergeAgain methodology

This document describes how MergeAgain generates histories, executes real dbt materializations, compares results, minimizes counterexamples and produces reports. It also records the bounded experiment scope, pinned versions, prior art and threats to validity.

## 1. Question and experiment design

**Question:** For a dbt incremental model with a given materialization strategy, does replaying a sequence of source arrivals (batch by batch) produce the same final relation as rebuilding from the equivalent current source state?

For a fixture `F`, a history `H = [B1, B2, ..., Bn]` and a contract `C`:

1. Batch 1 applies source upserts to `raw_events` in a fresh disposable DuckDB database. Both the incremental model `F` and its full-rebuild twin `F__full` are materialized with one `dbt run` (the incremental table does not exist yet, so `is_incremental()` is false for both).
2. For each later batch `Bk`, operations are applied to `raw_events` in order (upserts replace rows with the same `dataset.key`, deletes remove rows, `_ingest_seq` is stamped with `k`), then one `dbt run --select <F> <F>__full` executes:
   - `<F>` runs its incremental materialization with the configured strategy (`append`, `delete+insert`, `merge`), `unique_key` and optional `post_hook`.
   - `<F>__full` is a table model with the same SQL body rendered with `is_incremental() == False`; it is dropped/recreated from the current source state on every invocation.
3. After the dbt run, both relations are fetched from DuckDB and compared under contract `C`.
4. The first batch where the comparison is unequal (or the incremental model fails to execute) is the **first divergence batch**. Execution stops there.

A **defective** fixture is expected to diverge on at least one configured history. A **control** fixture is expected to remain equivalent on every configured history at every batch.

### Reference semantics

The reference is the **full source state currently in `raw_events`** after the batch, materialized through the model's own non-incremental SQL branch. This is deliberate:

- It requires no second hand-written transformation; the model's `{% else %}` / non-incremental SQL is the specification.
- The twin table is rebuilt fresh every batch, so it is equivalent to a full refresh of the current source state.
- As an additional check, two live tests run `dbt run --full-refresh` on the incremental model alongside the twin after the complete history and confirm identical results (`run_full_refresh_pair` in `executor.py`). This validates the twin construction for those cases; the per-batch reference is still the twin table model.

Because the source table is a current-state table keyed by `dataset.key`, re-upserting the same source key within or across batches leaves only the latest row visible to dbt. A "stale replay" that is overwritten in source state cannot be observed by a model reading `raw_events`; history generators therefore use replays of unchanged rows (duplicate delivery) and corrections that update the source row. Grouping-key changes are upserts of the same source key with a new group value and a later timestamp. Physical deletes remove the row from `raw_events`, while soft deletes upsert `is_deleted = true` when the dataset has that column.

## 2. Harness and dbt project

Each scenario gets a disposable directory under `<runtime>/scenarios/<sid>-<nonce>/` containing:

- `project/dbt_project.yml`, `project/profiles.yml`
- `project/models/<fixture_id>.sql` — `{{ config(materialized='incremental', incremental_strategy=..., unique_key=..., [post_hook=...]) }}` + fixture SQL body
- `project/models/<fixture_id>__full.sql` — `{{ config(materialized='table') }}` + same SQL body
- `scenario.duckdb`, `target/`, `logs/`

The dbt profile points at `{{ env_var('MERGEAGAIN_DUCKDB_PATH') }}`, schema `main`, `threads: 1` and settings `threads: 1`, `memory_limit: "1GB"`. The harness opens the same DuckDB file with the default base configuration and applies `SET threads = 1` and `SET memory_limit = '1GB'` per session; different DuckDB base configurations cannot open the same file concurrently in one process. dbt is invoked in-process with `dbtRunner().invoke([...])` using `--no-partial-parse --no-version-check --no-send-anonymous-usage-stats --no-write-json --log-level none` to stay offline, quiet and fast. A fresh working directory is used per execution because dbt-duckdb can keep a database instance alive in-process after an invocation. One `dbt run` invocation covers both models and one batch. Local timing is roughly 0.85–1.0 s per invocation.

After each scenario completes, its result JSON is written atomically to `<runtime>/cache/<sid>.json`, where `sid = sha256(fixture_fingerprint | canonical_history | engine_versions)[:24]`. The fixture fingerprint covers id, SQL, strategy, unique_key, post_hook, contract and dataset. The disposable scenario directory is removed (unless `keep_db=True` via the Python API). A rerun loads the cache when `use_cache=True`; because skipped results are deterministic, interruption only loses the active scenario. Two worker processes (`--workers 2`, spawn context) parallelize scenarios while each database remains single-threaded and bounded to 1 GB, keeping the aggregate at two DuckDB threads. Completed fixture reports exclude durations and timestamps.

## 3. History model and generators

An operation is `{"op": "upsert", "row": {...}}` or `{"op": "delete", "key": {...}}`. A batch is an ordered list of operations; batch 1 is the initial load. Generator parameters live under `histories[].params`.

| Generator | Construction | Default parameters |
|---|---|---|
| `chronological` | Sort rows by `(time_column, source key)`; split into `batches` contiguous chunks; each chunk is one batch of upserts. | `time_column: event_time` |
| `late_arrival` | Natural chunks over `batches`. Remove the earliest row of chunk 1 (initial load), keep chunks non-empty, append the removed row to the final batch. Fails validation if no strictly later timestamp exists after it. | `time_column` |
| `equal_timestamps` | Natural chunks; require a boundary where the last timestamp of chunk `i` equals the first timestamp of chunk `i+1`. If none exists, find an adjacent equal-timestamp pair in sorted order and rebuild chunks so a boundary falls inside that tie. Fails if the dataset has no timestamp tie. | `time_column` |
| `duplicate_batch` | Chunk rows into `batches-1` chunks, then append a replay of chunk `replay_batch` (default index 1, the first arrival batch) as the final batch with identical upserts. | `replay_batch: 1` |
| `correction` | Chunk rows into `batches-1` chunks; final batch upserts one row (default `dataset.rows[0]`) with numeric `value_columns` increased by `correction_delta` and `event_time` shifted per `correction_time`: `same`, `later` (+1 day) or `earlier` (−1 day). Total batches = requested `batches`. | `target_row: 0`, `value_columns: [amount]`, `correction_delta: 5`, `correction_time: later`, `time_delta_days: 1` |
| `key_change` | Chunk rows into `batches-1` chunks; final batch upserts one row with `group_column` changed to `new_group_value` (default `max(values)+1` for integers, else `<old>_moved`) and `time_column` shifted per `time_shift` (`later` default). | `group_column: customer_id`, `target_row: 0`, `time_shift: later` |
| `soft_delete` | Like `key_change` but sets `is_deleted = true`; requires the column. | `target_row: 0`, `time_shift: later` |
| `hard_delete` | Chunk rows into `batches-1` chunks; final batch contains one `delete` op for `target_row`. | `target_row: 0` |
| `mixed` | Requires `batches >= 3`. Chronological base occupies `max(2, batches-2)` chunks. Penultimate batch re-delivers and replays previously loaded rows (selected to exclude correction/key targets). Final batch applies a correction (`correction_time` chosen by seeded RNG from `same`/`later`) and, when `group_column` is given, a grouping-key change on another row (time shift also seeded). | `value_columns: []`, optional `group_column`, `correction_delta: 5` |

`random.Random(seed)` is used only by `mixed` for choosing `same`/`later`; all other generators are pure functions of fixture rows and parameters. Generated histories are validated against dataset columns and source key shape. Empty batches are removed before execution; non-chronological generators must produce at least two non-empty batches.

## 4. Equivalence contracts

Comparison is implemented in pure Python in `compare.py` over rows fetched with `SELECT *` from `main."<id>"` and `main."<id>__full"`. Column order must match; a mismatch is recorded as `schema_mismatch`.

### `mode: exact`

Row multisets are compared with `collections.Counter` over full row tuples. This catches missing rows, extra rows, duplicate rows and value changes. Signature: `missing_rows`, `extra_rows`, `row_mismatch`. Details include up to 20 sampled missing/extra rows and counts.

### `mode: keyed`

Requires `key`. Non-ignored columns form the value tuple (including key columns for reporting); ignored columns are dropped. Steps:

1. **Key multiplicity:** group rows by key. If either side has any key with more than one row, the comparison fails with `duplicate_keys`, even if both sides have identical duplicates. Details list duplicate keys/counts per side.
2. **Key presence:** keys only in the full rebuild are missing (`missing_rows` when alone), keys only in the incremental result are extra (`extra_rows` when alone).
3. **Values:** for keys present once on each side, non-ignored value tuples must match; otherwise `changed_values` (or `key_mismatch` when combined with missing/extra keys).

### History-retaining models

`history_retaining: true` is only valid with `equivalence.mode: keyed`, `retention: declared_history` and a non-empty `justification`. `retention: declared_history` is invalid without `history_retaining: true`; `ignore_columns` requires a non-empty justification and is rejected in `exact` mode. This makes the exemption explicit: the fixture states which columns may legitimately differ between an incremental table and a full rebuild, and why. `ctrl_history_retaining_first_seen` demonstrates a model that keeps the first observed `_ingest_seq` per customer across corrections; the ignored column differs after a correction, while business columns must still match. A live test confirms the same history fails under a strict contract without that column exemption.

## 5. Minimization

Given a failing history, `minimize.py` treats a history execution as a black-box oracle and seeks a small history that still diverges with at least two non-empty batches (so the reproduction still includes an initial load plus an incremental run). Candidate histories are normalized (empty batches dropped). The oracle memoizes results by canonical JSON of the history; `oracle_calls` counts wrapper queries and `oracle_unique_evaluations` counts distinct histories actually executed through the cache.

Two phases are applied:

1. **Batch reduction:** the initial load batch is fixed; arrival batches are candidate tokens. Batch subsets are tested.
2. **Operation reduction:** all remaining operations are flattened into tokens tagged with their batch order. Any subset preserving relative order is rebuilt into a candidate history; removing all operations of a batch drops that batch.

The reduction algorithm is either Zeller's `ddmin` (default; complement-first splitting with granularity growth) or greedy 1-minimal removal (`--algorithm greedy`). The result is 1-minimal with respect to single-operation and single-arrival-batch removal under the oracle. It preserves **divergence**, not the original divergence signature, batch number or failure pattern; the minimal history's own first divergence is re-executed (or taken from the memoized oracle result) and reported. A live test verifies both algorithms on real dbt runs.

## 6. Corpus construction

The corpus under `fixtures/` was authored for this project (Apache-2.0). It has 20 defective and 20 control fixtures. Datasets are tiny (4–6 rows) synthetic event tables with columns `id`, `customer_id`, `amount`, `event_time` (and `is_deleted` for soft-delete datasets), source key `id`, and an aggregate or row-level output.

Defective patterns (13 distinct labels):

| Pattern | Fixtures | Strategies |
|---|---|---|
| `late_arrival_missed` | `d01`, `d02`, `d03` | delete+insert, merge, append |
| `late_correction_missed` | `d20` | merge |
| `boundary_duplication` | `d04`, `d05` | append |
| `duplicate_replay_not_idempotent` | `d06` | append |
| `correction_ignored` | `d07`, `d08` | merge, append |
| `batch_scoped_aggregate_overwrite` | `d09`, `d10` | delete+insert, merge |
| `hard_delete_ignored` | `d11`, `d12` | merge, delete+insert |
| `soft_delete_stale_row` | `d13` | append |
| `soft_delete_stale_group` | `d14` | delete+insert |
| `grouping_key_stale_group` | `d15`, `d16` | delete+insert, merge |
| `merge_duplicate_key_source` | `d17` | merge |
| `wrong_unique_key_grain` | `d18` | delete+insert |
| `missing_unique_key_appends` | `d19` | delete+insert |

Controls cover affected-group recomputation from current source state (`ctrl_affected_*`, `ctrl_soft_delete_affected_delete_insert`), ingestion-watermark row models (`ctrl_row_merge_ingest_watermark`, `ctrl_event_level_delete_insert`, `ctrl_row_merge_latest`, `ctrl_row_delete_insert_latest`), full recomputation with incremental-only stale-key cleanup hooks (`ctrl_full_recompute_*`, `ctrl_key_change_recompute_merge`, `ctrl_soft_delete_cleanup_*`), append-only immutable event models (`ctrl_append_*`), latest-per-key dedupe (`ctrl_latest_per_key_*`), a composite-key daily grain model (`ctrl_daily_grain_composite_key_delete_insert`), a multi-measure aggregate (`ctrl_affected_merge_multi_measure`) and a declared-history model (`ctrl_history_retaining_first_seen`). Each control runs 3–6 histories, including late arrivals, equal timestamps, duplicate batches and mutations where semantically applicable. Controls are expected to stay equivalent on every batch of every configured history.

Limits of the corpus design: fixtures are synthetic and small, models are simple single-source SQL, and the corpus was written alongside the tool. It is not a random or representative sample of real dbt projects, and 20/20 detection is conditional on these designed defects.

## 7. Reports and deterministic exports

`reports.py` writes:

- `corpus_results.json`: schema version, engine versions, summary metrics and sorted per-fixture results (histories, divergence details, minimal history, minimization metadata). No timestamps or durations.
- `results.csv`: per-fixture outcome and reduction counts.
- `junit.xml`: one test case per fixture (`tests = fixtures`, `failures` = unmet expectations), with detailed failure/system-out text. It contains no timestamp attribute and is generated without wall-clock data.
- `summary.md`: totals, defective and control tables, pattern counts, strategy counts and minimal divergence signatures.
- `fixtures/<id>.minimal.yaml`: the fixture with an explicit minimal `history` and an `observed` block (first divergence, comparison details, minimization metadata). This file reloads through the normal fixture parser (tested) and replays the divergence.
- `differences/<id>.difference.sql`: diagnostic DuckDB SQL for `main."<id>"` vs `main."<id>__full"`. Exact contracts use two `EXCEPT ALL` branches; keyed contracts check duplicate keys and compare joined values with `IS DISTINCT FROM`. Observed differing rows are included as SQL comments.

Determinism is tested by generating reports twice into different directories (including reversed input order) and comparing bytes. Observed metadata keys are recursively sorted so a report generated from a warm cache matches a cold run.

## 8. Adapter behavior probe

`experiments/run_adapter_probe.py` (`mergeagain/probe.py`) runs six isolated dbt-duckdb scenarios against the pinned engine and records compiled SQL (temporary relation suffix stripped) and row states:

| Probe | Observed on dbt-duckdb 1.12.0 / DuckDB 2.0.1 |
|---|---|
| `merge_without_unique_key` | Compiles `MERGE ... ON (FALSE) ...`; incremental run inserts the new row without matching existing rows; no error. |
| `delete_insert_without_unique_key` | Compiles plain `INSERT ... SELECT` with no `DELETE`; target accumulates duplicate rows; no error. |
| `merge_duplicate_source_keys_new_key` | Both source rows sharing a new `customer_id` are inserted; target has two rows for that key. |
| `merge_duplicate_source_keys_existing_key` | No error; target is updated to one of the two duplicate source rows (one silently wins). |
| `delete_insert_duplicate_source_keys_existing_key` | Target row deleted, then both source rows inserted; duplicate keys remain. |
| `merge_composite_unique_key` | Predicate is `ON (a = a AND b = b)`; matching composite key updates the target row. |

These results are empirical and version-specific. They explain why the corpus includes `d19_missing_unique_key_delete_insert` and `d17_merge_duplicate_source_keys`, and why equivalent controls dedupe incoming batches explicitly. No upstream issue was filed.

## 9. Pinned environment and reproducibility

- Python 3.12 (`uv.lock` pins all dependencies); package requires Python >=3.11,<4.
- `dbt-core==1.12.8`, `dbt-duckdb==1.12.0`, `duckdb==2.0.1`, `PyYAML>=6.0.2,<7`; dev: `pytest`, `ruff`.
- No network access is required to run tests or corpora after installation; dbt Hub packages are not used. `--no-version-check` and `--no-send-anonymous-usage-stats` suppress dbt network/telemetry behavior, and dbt's anonymous usage setting is disabled by CLI flag.
- Vectorized parallelism is avoided; scenarios are independent and deterministic from fixture + seed + engine versions. Cache keys include engine versions and fixture fingerprint so dependency or model edits invalidate stale results.
- CI (`.github/workflows/ci.yml`) has two self-contained `ubuntu-latest` jobs: `unit` (ruff, offline pytest, `uv build`) and `live` (`pytest -m live`, real dbt runs). No secrets or paid services are used.

## 10. Threats to validity and limitations

- **Construct validity of the reference:** the twin table executes the model's non-incremental branch, not an independently written specification. If the non-incremental branch itself contains the bug (e.g. the intended business logic is wrong in both branches), equivalence testing will not detect it. It tests incremental-vs-rebuild consistency, not business correctness.
- **Twin vs `--full-refresh`:** the per-batch reference is a table model, not `dbt run --full-refresh` of the incremental model. They agree on the two controls checked by `run_full_refresh_pair`, but hooks with `is_incremental()` semantics run only on the incremental side, so a fixture's hook must not change the full-rebuild semantics.
- **Synthetic corpus bias:** fixtures were authored with intended defects in mind; detection of real-world models may be lower. No external public model repository was cloned, adapted or executed in v0.1.0, so the proposal's "three distinct failure patterns in public implementations" criterion is explicitly not met; the three-pattern claim is limited to documented/curated patterns and version-specific adapter probes.
- **Adapter scope:** only DuckDB via dbt-duckdb 1.12.0. Missing-unique-key degradation and duplicate-key behavior may differ across adapters (e.g. warehouses that enforce `MERGE` source uniqueness or raise on duplicate keys).
- **History space:** nine generators cover delayed events, equal timestamps, duplicate batches, corrections, grouping-key changes, soft/hard deletes and a seeded mixed composition. They do not explore arbitrary operation sequences, multiple concurrent sources, schema evolution, late-arriving deletes of unknown keys, or cross-model dependencies.
- **Minimization:** reduction preserves failure existence, not the failure class/signature. The oracle executes real dbt per candidate, so minimization cost grows with history size and can dominate runtime. Results depend on the deterministic greedy choice; different algorithms may return different minimal histories of similar size.
- **Performance:** dbt startup/parse overhead (~0.85–1.0 s per invocation) makes full cold corpus runs a multi-minute batch job, not an interactive test. All timing numbers are from the EliteDesk local run and CI may differ.
- **Prior-art search:** bounded, based on the proposal plus spot checks of the cited repositories and issue status; not an exhaustive novelty or competitor benchmark.
