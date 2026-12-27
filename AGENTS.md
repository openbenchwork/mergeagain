# AGENTS.md — mergeagain

Project instructions for the MergeAgain repository. Workspace charter lives in
`~/workspaces/AGENTS.md`; machine facts in `~/.config/opencode/AGENTS.md`.

## What this is

Public Apache-2.0 project (`openbenchwork/mergeagain`): adversarial arrival-history
testing for dbt incremental models with real `dbt-core` + `dbt-duckdb` execution,
full-rebuild equivalence comparison, history minimization and report/fixture export.
No services, timers, ports, listeners, secrets, paid APIs or network calls at runtime.

## Commands

```bash
uv sync --frozen --extra dev
uv run ruff check .
uv run pytest -m "not live" -q      # offline unit tests (<1s)
uv run pytest -m live -q            # real dbt runs (~1-1.5 min)
uv run mergeagain validate fixtures
uv run mergeagain check fixtures/d01_strict_watermark_delete_insert.yaml --runtime-dir .runtime
uv run mergeagain corpus fixtures --out reports --runtime-dir .runtime --workers 2
uv run python experiments/run_corpus.py --workers 2          # regenerate reports/ (warm cache)
uv run python experiments/run_adapter_probe.py               # regenerate reports/adapter_behavior.json
uv build
```

Pinned engine: Python 3.12, `dbt-core==1.12.8`, `dbt-duckdb==1.12.0`,
`duckdb==2.0.1` (see `pyproject.toml`, `uv.lock`). Python 3.11–3.13 supported;
CI uses 3.12.

## Layout

- `src/mergeagain/models.py` — fixture dataclasses, YAML loading, validation, equivalence contract rules.
- `src/mergeagain/history.py` — deterministic generators (`chronological`, `late_arrival`, `equal_timestamps`, `duplicate_batch`, `correction`, `key_change`, `soft_delete`, `hard_delete`, `mixed`).
- `src/mergeagain/compare.py` — pure-Python row-multiset and keyed comparison.
- `src/mergeagain/dbtproject.py` — renders the two-model disposable dbt project (`<id>` incremental, `<id>__full` table twin).
- `src/mergeagain/executor.py` — applies batches to DuckDB `raw_events`, invokes `dbtRunner` in-process, compares, caches results under `.runtime/cache/`.
- `src/mergeagain/minimize.py` — `ddmin` and greedy 1-minimal reduction with memoized oracle.
- `src/mergeagain/runner.py` — fixture/corpus orchestration and worker processes.
- `src/mergeagain/reports.py` — deterministic JSON/CSV/JUnit/Markdown, minimal YAML and SQL difference export.
- `src/mergeagain/probe.py` — empirical dbt-duckdb adapter behavior probes.
- `src/mergeagain/cli.py` — `mergeagain` CLI (`validate`, `generate`, `check`, `corpus`).
- `fixtures/` — 40 checked-in fixture YAMLs (20 defective + 20 controls). Corpus is curated synthetic fixtures.
- `tests/` — offline tests (no marker) and real-dbt tests marked `live`.
- `experiments/` — deterministic report regeneration scripts.
- `reports/` — checked-in generated evidence plus hand-written `reports/findings.md` narrative.
- `docs/methodology.md` — detailed methodology, prior art, threats to validity.

## Project rules

- **Do not hand-edit generated report numbers** (`reports/corpus_results.json`, `results.csv`, `junit.xml`, `summary.md`, `fixtures/*.minimal.yaml`, `differences/*.sql`, `adapter_behavior.json`). Change code/fixtures and regenerate with `experiments/run_corpus.py` / `experiments/run_adapter_probe.py`. `reports/findings.md` is narrative and must match generated numbers.
- **Equivalence contracts are mandatory.** History-retaining models must set `history_retaining: true`, `equivalence.mode: keyed`, `retention: declared_history` and a non-empty justification. `ignore_columns` requires justification. Never loosen a contract just to make a control pass.
- **Defective fixtures must stay defective; controls must stay clean** on all configured histories. `mergeagain check`/`corpus` exits nonzero if expectations are not met; do not add fixtures that rely on execution errors unless intentional and documented (`execution_error` is a recorded divergence kind).
- **Model SQL body only** in fixtures: no `{{ config(...) }}` inside `model:`; strategy, unique_key, materialization and optional `post_hook` come from fixture fields and are rendered by `dbtproject.py`.
- **Harness column:** dataset columns must not be named `_ingest_seq` (reserved; 1-based arrival batch stamped by the harness). Batch 1 is the initial load. Source key is `dataset.key`.
- **Determinism:** reports exclude timestamps/durations and sort fixtures/keys. Exported minimal YAML `observed` is recursively key-sorted so warm-cache and cold runs are byte-identical.
- **Resource limits:** every DuckDB connection uses `threads=1`, `memory_limit='1GB'`; `--workers` max 2 for corpus runs. Keep runtime artifacts under ignored `.runtime/`; never commit `.duckdb` files, caches or `dist/`.
- **dbt gotchas:** `dbtRunner().invoke` runs in-process; pass `--no-partial-parse --no-version-check --no-send-anonymous-usage-stats --no-write-json --log-level none`. Each scenario must use a fresh disposable directory (already done with a unique suffix) because dbt-duckdb can keep a DuckDB instance alive in-process after an invocation; reusing a just-deleted DB path causes cached-instance errors. Harness connections must use default DuckDB base config plus `SET threads/memory_limit` (a different base config conflicts with dbt's connection).
- **Offline tests must not import dbt at module import time** (`executor.py` imports `dbtRunner` lazily). Live tests require installed pinned dependencies; CI live job runs them on `ubuntu-latest`.
- **No upstream issue/PR filing**, no network calls at runtime, no paid APIs, no secrets. Do not touch workspace-level files or sibling projects.

## State (v0.1.0)

- Checked-in corpus result: 20/20 defective detected, 20/20 controls clean, 40/40 expectations met; 100 configured histories; 20 minimized 79→40 batches and 112→41 ops; 82 unique minimized-history oracle evaluations.
- `reports/adapter_behavior.json`: 6/6 probe cases succeed; dbt-duckdb 1.12.0 compiles merge-without-unique_key to `ON (FALSE)` and delete+insert-without-unique_key to plain `INSERT`; duplicate merge source keys are silently accepted.
- CI: `.github/workflows/ci.yml` runs `unit` (ruff, offline pytest, uv build) and `live` (pytest -m live) on GitHub Actions.
- Release v0.1.0 is the current published release.
