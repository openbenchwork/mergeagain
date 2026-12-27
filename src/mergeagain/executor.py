"""Execute arrival histories against real dbt-core + dbt-duckdb materializations."""

from __future__ import annotations

import importlib.metadata
import json
import os
import shutil
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import __version__
from .compare import ComparisonResult, compare_rows
from .dbtproject import full_model_name, write_project
from .history import state_after_batch
from .models import (
    SUPPORTED_TYPES,
    Dataset,
    Fixture,
    History,
    canonical_json,
    sha256_text,
)

ENGINE_SCHEMA_VERSION = 1
DEFAULT_RUNTIME_DIR = ".runtime"


class ExecutionError(RuntimeError):
    """Raised when the harness itself cannot complete a scenario."""


def engine_versions() -> dict[str, Any]:
    def _ver(name: str) -> str:
        try:
            return importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:  # pragma: no cover
            return "not-installed"

    return {
        "mergeagain": __version__,
        "dbt_core": _ver("dbt-core"),
        "dbt_duckdb": _ver("dbt-duckdb"),
        "duckdb": _ver("duckdb"),
        "engine_schema": ENGINE_SCHEMA_VERSION,
    }


def engine_key() -> str:
    return sha256_text(canonical_json(engine_versions()))[:12]


@dataclass
class ExecutionResult:
    fixture_id: str
    history_digest: str
    status: str  # "equivalent" | "diverged"
    executed_batches: int
    total_batches: int
    batches: list[dict[str, Any]] = field(default_factory=list)
    first_divergence: dict[str, Any] | None = None
    inc_model: str = ""
    full_model: str = ""
    engine: dict[str, Any] = field(default_factory=dict)
    duration_s: float = 0.0
    cached: bool = False

    @property
    def diverged(self) -> bool:
        return self.first_divergence is not None

    def to_dict(self, include_cache_flag: bool = False) -> dict[str, Any]:
        out = {
            "fixture_id": self.fixture_id,
            "history_digest": self.history_digest,
            "status": self.status,
            "executed_batches": self.executed_batches,
            "total_batches": self.total_batches,
            "batches": self.batches,
            "first_divergence": self.first_divergence,
            "inc_model": self.inc_model,
            "full_model": self.full_model,
            "engine": self.engine,
        }
        if include_cache_flag:
            out["duration_s"] = round(self.duration_s, 3)
            out["cached"] = self.cached
        return out

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ExecutionResult:
        return cls(
            fixture_id=raw["fixture_id"],
            history_digest=raw["history_digest"],
            status=raw["status"],
            executed_batches=int(raw["executed_batches"]),
            total_batches=int(raw["total_batches"]),
            batches=list(raw.get("batches", [])),
            first_divergence=raw.get("first_divergence"),
            inc_model=raw.get("inc_model", ""),
            full_model=raw.get("full_model", ""),
            engine=dict(raw.get("engine", {})),
        )


def _connect(db_path: Path):
    import duckdb

    # dbt-duckdb opens the same DuckDB file in-process with its default base
    # configuration and applies settings via SET.  Keep the harness connection
    # on the default base configuration as well and apply the same limits per
    # session so concurrent connections remain compatible.
    con = duckdb.connect(str(db_path))
    con.execute("SET threads = 1")
    con.execute("SET memory_limit = '1GB'")
    return con


def _create_raw_table(con, dataset: Dataset) -> None:
    cols = [f'"{c.name}" {SUPPORTED_TYPES[c.type]}' for c in dataset.columns]
    cols.append('"_ingest_seq" INTEGER NOT NULL')
    con.execute(f"CREATE TABLE raw_events ({', '.join(cols)})")


def apply_batch_to_raw(con, fixture: Fixture, batch, batch_no: int) -> None:
    """Apply one batch's operations in order to ``raw_events``.

    Upserts stamp ``_ingest_seq`` with the 1-based batch number; physical
    deletes remove the row entirely.
    """
    dataset = fixture.dataset
    names = [c.name for c in dataset.columns] + ["_ingest_seq"]
    collist = ", ".join(f'"{n}"' for n in names)
    placeholders = ", ".join("?" for _ in names)
    key_cols = dataset.key
    where = " AND ".join(f'"{k}" = ?' for k in key_cols)
    for op in batch.ops:
        if op.op == "upsert":
            assert op.row is not None
            values = [op.row[c.name] for c in dataset.columns] + [batch_no]
            con.execute(f"DELETE FROM raw_events WHERE {where}", [op.row[k] for k in key_cols])
            con.execute(
                f"INSERT INTO raw_events ({collist}) VALUES ({placeholders})", values
            )
        elif op.op == "delete":
            assert op.key is not None
            con.execute(f"DELETE FROM raw_events WHERE {where}", [op.key[k] for k in key_cols])
        else:
            raise ExecutionError(f"unknown source op {op.op!r}")


def _fetch_relation(con, name: str) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = con.execute(f'SELECT * FROM main."{name}"')
    columns = [d[0] for d in cur.description]
    return columns, cur.fetchall()


def _result_error_message(res) -> str:
    messages: list[str] = []
    for node_result in res.result or []:
        status = getattr(node_result, "status", None)
        status_value = getattr(status, "value", status)
        if str(status_value).lower() not in ("success", "pass"):
            node = getattr(getattr(node_result, "node", None), "name", "?")
            message = str(getattr(node_result, "message", "") or "").strip()
            messages.append(f"{node}: {status_value}: {message}")
    if res.exception is not None:
        messages.append(f"{type(res.exception).__name__}: {res.exception}")
    if not messages:
        messages.append("dbt invocation failed without a model result or exception")
    return "\n".join(messages)


def invoke_dbt(args: list[str], db_path: Path) -> tuple[bool, str | None]:
    """Run ``dbt`` in-process with the DuckDB path bound to this scenario."""
    from dbt.cli.main import dbtRunner

    old = os.environ.get("MERGEAGAIN_DUCKDB_PATH")
    os.environ["MERGEAGAIN_DUCKDB_PATH"] = str(db_path)
    try:
        res = dbtRunner().invoke(args)
    finally:
        if old is None:
            os.environ.pop("MERGEAGAIN_DUCKDB_PATH", None)
        else:
            os.environ["MERGEAGAIN_DUCKDB_PATH"] = old
    if res.success:
        return True, None
    return False, _result_error_message(res)


def dbt_run_args(
    project_dir: Path,
    target_dir: Path,
    log_dir: Path,
    model_names: list[str],
) -> list[str]:
    return [
        "run",
        "--select",
        *model_names,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
        "--target-path",
        str(target_dir),
        "--log-path",
        str(log_dir),
        "--no-partial-parse",
        "--no-version-check",
        "--no-send-anonymous-usage-stats",
        "--no-write-json",
        "--log-level",
        "none",
    ]


def scenario_id(fixture: Fixture, history: History) -> str:
    payload = f"{fixture.fingerprint()}|{history.canonical()}|{engine_key()}"
    return sha256_text(payload)[:24]


def run_history(
    fixture: Fixture,
    history: History,
    *,
    runtime_dir: str | Path = DEFAULT_RUNTIME_DIR,
    use_cache: bool = True,
    keep_db: bool = False,
) -> ExecutionResult:
    """Execute ``history`` against the fixture's incremental and full models.

    Stops at the first divergent batch and records the comparison details.
    Completed scenario results are cached under ``<runtime>/cache`` keyed by
    fixture SQL/dataset, history content and pinned engine versions.
    """
    history = history.normalize()
    runtime = Path(runtime_dir).resolve()
    cache_dir = runtime / "cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    sid = scenario_id(fixture, history)
    cache_file = cache_dir / f"{sid}.json"
    if use_cache and cache_file.exists() and not keep_db:
        try:
            raw = json.loads(cache_file.read_text(encoding="utf-8"))
            result = ExecutionResult.from_dict(raw)
            result.cached = True
            return result
        except (json.JSONDecodeError, KeyError, TypeError):
            cache_file.unlink(missing_ok=True)

    started = time.monotonic()
    # Use a fresh directory per execution.  dbt-duckdb can keep a DuckDB
    # database instance alive in-process after an invocation, so reusing a
    # just-deleted database path would hit the cached instance.  The cache key
    # (sid) stays deterministic; only the disposable working path is unique.
    scenario_dir = runtime / "scenarios" / f"{sid}-{uuid.uuid4().hex[:10]}"
    if scenario_dir.exists():
        shutil.rmtree(scenario_dir)
    scenario_dir.mkdir(parents=True)
    project_dir = scenario_dir / "project"
    target_dir = scenario_dir / "target"
    log_dir = scenario_dir / "logs"
    db_path = scenario_dir / "scenario.duckdb"
    write_project(project_dir, fixture)
    inc_name = fixture.id
    full_name = full_model_name(fixture.id)
    args = dbt_run_args(project_dir, target_dir, log_dir, [inc_name, full_name])
    digest = sha256_text(history.canonical())[:16]
    versions = engine_versions()

    batches_observed: list[dict[str, Any]] = []
    first_divergence: dict[str, Any] | None = None
    executed = 0
    try:
        con = _connect(db_path)
        try:
            _create_raw_table(con, fixture.dataset)
            con.close()
            for idx, batch in enumerate(history.batches, start=1):
                executed = idx
                con = _connect(db_path)
                try:
                    apply_batch_to_raw(con, fixture, batch, idx)
                finally:
                    con.close()
                ok, error_message = invoke_dbt(args, db_path)
                observation: dict[str, Any] = {
                    "batch": idx,
                    "equal": False,
                    "signature": "execution_error" if not ok else "",
                    "summary": "",
                    "comparison": None,
                    "execution_error": error_message if not ok else None,
                }
                if not ok:
                    observation["summary"] = f"dbt model execution error: {error_message}"
                    batches_observed.append(observation)
                    first_divergence = observation
                    break
                con = _connect(db_path)
                try:
                    inc_cols, inc_rows = _fetch_relation(con, inc_name)
                    full_cols, full_rows = _fetch_relation(con, full_name)
                finally:
                    con.close()
                if inc_cols != full_cols:
                    comparison = ComparisonResult(
                        equal=False,
                        signature="schema_mismatch",
                        summary=(
                            f"column mismatch: incremental={inc_cols} full_rebuild={full_cols}"
                        ),
                        inc_rows=len(inc_rows),
                        full_rows=len(full_rows),
                        details={"incremental_columns": inc_cols, "full_columns": full_cols},
                    )
                else:
                    comparison = compare_rows(inc_rows, full_rows, inc_cols, fixture.equivalence)
                observation.update(
                    {
                        "equal": comparison.equal,
                        "signature": comparison.signature,
                        "summary": comparison.summary,
                        "comparison": comparison.to_dict(),
                    }
                )
                batches_observed.append(observation)
                if not comparison.equal:
                    first_divergence = observation
                    break
        finally:
            try:
                con.close()
            except Exception:  # pragma: no cover - already closed
                pass
    except Exception as exc:
        # Surface harness failures with scenario context, leaving the scenario
        # directory in place for debugging.
        raise ExecutionError(
            f"scenario {sid} for fixture {fixture.id} failed in harness: {type(exc).__name__}: {exc}"
        ) from exc

    result = ExecutionResult(
        fixture_id=fixture.id,
        history_digest=digest,
        status="diverged" if first_divergence is not None else "equivalent",
        executed_batches=executed,
        total_batches=len(history.batches),
        batches=batches_observed,
        first_divergence=first_divergence,
        inc_model=f"main.{inc_name}",
        full_model=f"main.{full_name}",
        engine=versions,
        duration_s=time.monotonic() - started,
    )
    cache_file.write_text(
        json.dumps(result.to_dict(), sort_keys=True, indent=2), encoding="utf-8"
    )
    if not keep_db:
        shutil.rmtree(scenario_dir, ignore_errors=True)
    return result


def run_full_refresh_reference(
    fixture: Fixture,
    history: History,
    *,
    runtime_dir: str | Path = DEFAULT_RUNTIME_DIR,
) -> tuple[list[str], list[tuple[Any, ...]]]:
    """Build the fixture incremental model with ``--full-refresh`` after the
    full history and return its rows.

    Used by tests to confirm the twin table model agrees with dbt's own
    full-refresh path of the incremental model.
    """
    runtime = Path(runtime_dir).resolve()
    sid = "fullrefresh-" + sha256_text(fixture.fingerprint() + history.canonical())[:16]
    work = runtime / "scenarios" / f"{sid}-{uuid.uuid4().hex[:10]}"
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    project_dir = work / "project"
    write_project(project_dir, fixture)
    db_path = work / "scenario.duckdb"
    con = _connect(db_path)
    _create_raw_table(con, fixture.dataset)
    con.close()
    for idx, batch in enumerate(history.batches, start=1):
        con = _connect(db_path)
        apply_batch_to_raw(con, fixture, batch, idx)
        con.close()
    base_args = dbt_run_args(project_dir, work / "target", work / "logs", [fixture.id])
    # Full refresh flag replaces "run" as run --full-refresh.
    args = ["run", "--full-refresh"] + base_args[1:]
    ok, error = invoke_dbt(args, db_path)
    if not ok:
        raise ExecutionError(f"full-refresh reference failed for {fixture.id}: {error}")
    con = _connect(db_path)
    try:
        cols, rows = _fetch_relation(con, fixture.id)
    finally:
        con.close()
    shutil.rmtree(work, ignore_errors=True)
    return cols, rows


def run_full_refresh_pair(
    fixture: Fixture,
    history: History,
    *,
    runtime_dir: str | Path = DEFAULT_RUNTIME_DIR,
) -> tuple[ComparisonResult, list[str], list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    """Apply the whole history, then run the incremental model with
    ``--full-refresh`` alongside its twin in one dbt invocation.

    Both models render their non-incremental branch, so this checks that the
    twin table reference agrees with dbt's own full-refresh path.
    """
    history = history.normalize()
    runtime = Path(runtime_dir).resolve()
    sid = "fullrefresh-pair-" + sha256_text(fixture.fingerprint() + history.canonical())[:16]
    work = runtime / "scenarios" / f"{sid}-{uuid.uuid4().hex[:10]}"
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    project_dir = work / "project"
    write_project(project_dir, fixture)
    db_path = work / "scenario.duckdb"
    con = _connect(db_path)
    try:
        _create_raw_table(con, fixture.dataset)
        con.close()
        for idx, batch in enumerate(history.batches, start=1):
            con = _connect(db_path)
            try:
                apply_batch_to_raw(con, fixture, batch, idx)
            finally:
                con.close()
    finally:
        try:
            con.close()
        except Exception:  # pragma: no cover
            pass
    inc_name = fixture.id
    full_name = full_model_name(fixture.id)
    base_args = dbt_run_args(project_dir, work / "target", work / "logs", [inc_name, full_name])
    args = ["run", "--full-refresh"] + base_args[1:]
    ok, error = invoke_dbt(args, db_path)
    if not ok:
        raise ExecutionError(f"full-refresh pair failed for {fixture.id}: {error}")
    con = _connect(db_path)
    try:
        inc_cols, inc_rows = _fetch_relation(con, inc_name)
        full_cols, full_rows = _fetch_relation(con, full_name)
    finally:
        con.close()
    shutil.rmtree(work, ignore_errors=True)
    if inc_cols != full_cols:
        comparison = ComparisonResult(
            equal=False,
            signature="schema_mismatch",
            summary=f"column mismatch: incremental={inc_cols} full_rebuild={full_cols}",
            inc_rows=len(inc_rows),
            full_rows=len(full_rows),
            details={"incremental_columns": inc_cols, "full_columns": full_cols},
        )
    else:
        comparison = compare_rows(inc_rows, full_rows, inc_cols, fixture.equivalence)
    return comparison, inc_cols, inc_rows, full_rows


def current_source_state(fixture: Fixture, history: History, batch_index: int) -> dict:
    return state_after_batch(fixture, history, batch_index)
