# Changelog

All notable changes to MergeAgain are documented in this file.

## [0.1.0] - 2026-12-27

Initial public release.

### Added

- Python package and CLI `mergeagain` with `validate`, `generate`, `check` and `corpus` commands.
- Deterministic arrival-history generators: `chronological`, `late_arrival`, `equal_timestamps`, `duplicate_batch`, `correction`, `key_change`, `soft_delete`, `hard_delete` and seeded `mixed`.
- Real `dbt-core==1.12.8` + `dbt-duckdb==1.12.0` execution in disposable DuckDB 2.0.1 databases (1 thread, 1 GB per database), with one incremental model and one fresh full-rebuild twin table materialized per batch in a single `dbt run` invocation.
- Pure-Python row-multiset (`exact`) and keyed (`keyed`) comparison with key multiplicity, presence and value checks; mandatory equivalence contracts with explicit declared-history/ignored-column justification rules.
- History minimization with delta debugging (`ddmin`) and greedy 1-minimal reduction over batches and individual operations, memoized by canonical history content.
- Deterministic report exports: `corpus_results.json`, `results.csv`, `junit.xml`, `summary.md`, replayable `fixtures/*.minimal.yaml`, and DuckDB `differences/*.difference.sql`.
- Curated fixture corpus: 20 deliberately defective incremental model fixtures across 13 failure patterns and 20 equivalent control fixtures, covering `append`, `delete+insert` and `merge` (including composite unique keys and a declared-history control).
- Empirical dbt-duckdb adapter behavior probe (`reports/adapter_behavior.json`, 6 cases) documenting missing-`unique_key` degradation (`merge` → `ON (FALSE)`, `delete+insert` → plain `INSERT`) and duplicate source-key behavior.
- Scenario result cache and checkpointing under ignored `.runtime/`, plus optional two-worker corpus execution.
- Test suite: 29 offline unit tests and 9 live real-dbt tests (38 total, no skips), ruff configuration, `uv` lockfile and `uv build`.
- GitHub Actions CI with separate offline `unit` and real-dbt `live` jobs on `ubuntu-latest`.
- Documentation: `README.md`, `AGENTS.md`, `docs/methodology.md`, `reports/findings.md`, checked-in generated reports and an example GitHub Actions workflow.

### Findings (checked-in corpus)

- 20/20 deliberately defective fixtures detected; 20/20 equivalent controls clean across 100 configured histories.
- All 20 failures minimized from 79 batches / 112 operations to 40 batches / 41 operations using 82 unique minimized-history oracle evaluations.
- Adapter probe on the pinned versions: `merge` without `unique_key` compiles to `MERGE ... ON (FALSE)` and appends; `delete+insert` without `unique_key` compiles to a plain `INSERT`; duplicate merge source keys are accepted silently (new keys duplicate, existing keys pick one row).

### Known limitations

- Corpus is synthetic and authored alongside the tool; no external public dbt model implementations were reproduced, so the proposal's external-reproduction criterion is explicitly not met and reported as such.
- DuckDB / dbt-duckdb only (single pinned adapter version); simplified single-source model shape; equivalence contracts do not support tolerances or custom predicates; package is not published to PyPI.

[0.1.0]: https://github.com/openbenchwork/mergeagain/releases/tag/v0.1.0
