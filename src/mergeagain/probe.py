"""Empirical dbt-duckdb adapter behavior probes.

These probe real dbt materializations for edge cases that affect incremental
correctness: missing unique_key declarations and duplicate unique keys in one
incoming batch.  Results are version-specific and recorded in
``reports/adapter_behavior.json``.
"""

from __future__ import annotations

import re
import shutil
from pathlib import Path
from typing import Any

from .executor import _connect, engine_versions, invoke_dbt
from .models import jsonable

PROJECT_YML = """\
name: mergeagain_probe
version: "1.0.0"
config-version: 2
profile: mergeagain_probe
model-paths: ["models"]
target-path: "target"
log-path: "logs"
"""

PROFILES_YML = """\
mergeagain_probe:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: "{{ env_var('MERGEAGAIN_DUCKDB_PATH') }}"
      schema: main
      threads: 1
      settings:
        threads: 1
        memory_limit: "1GB"
"""

LATEST_BATCH_SQL = """\
select customer_id, id, amount, event_time, _ingest_seq
from raw_events
where _ingest_seq = (select max(_ingest_seq) from raw_events)
"""


def _case_config(strategy: str, unique_key: str | list[str] | None) -> str:
    parts = ["materialized='incremental'", f"incremental_strategy='{strategy}'"]
    if unique_key is not None:
        if isinstance(unique_key, str):
            parts.append(f"unique_key='{unique_key}'")
        else:
            cols = ", ".join(f"'{c}'" for c in unique_key)
            parts.append(f"unique_key=[{cols}]")
    return "{{ config(" + ", ".join(parts) + ") }}\n"


PROBE_CASES: list[dict[str, Any]] = [
    {
        "name": "merge_without_unique_key",
        "description": "dbt-duckdb merge strategy with no unique_key declared",
        "strategy": "merge",
        "unique_key": None,
        "batch_sizes": [1, 1],
        "batch_2_keys": ["existing"],
    },
    {
        "name": "delete_insert_without_unique_key",
        "description": "dbt-duckdb delete+insert strategy with no unique_key declared",
        "strategy": "delete+insert",
        "unique_key": None,
        "batch_sizes": [1, 1],
        "batch_2_keys": ["existing"],
    },
    {
        "name": "merge_duplicate_source_keys_new_key",
        "description": "merge with two source rows sharing a new unique_key value in one batch",
        "strategy": "merge",
        "unique_key": "customer_id",
        "batch_sizes": [1, 2],
        "batch_2_keys": ["new", "new"],
    },
    {
        "name": "merge_duplicate_source_keys_existing_key",
        "description": "merge with two source rows matching the same existing unique_key value in one batch",
        "strategy": "merge",
        "unique_key": "customer_id",
        "batch_sizes": [1, 2],
        "batch_2_keys": ["existing", "existing"],
    },
    {
        "name": "delete_insert_duplicate_source_keys_existing_key",
        "description": "delete+insert with two source rows sharing an existing unique_key value in one batch",
        "strategy": "delete+insert",
        "unique_key": "customer_id",
        "batch_sizes": [1, 2],
        "batch_2_keys": ["existing", "existing"],
    },
    {
        "name": "merge_composite_unique_key",
        "description": "merge with a composite unique_key (customer_id, event_day)",
        "strategy": "merge",
        "unique_key": ["customer_id", "event_day"],
        "batch_sizes": [1, 1],
        "batch_2_keys": ["existing"],
        "composite": True,
    },
]

COMPOSITE_SQL = """\
select customer_id, cast(event_time as date) as event_day, sum(amount) as total_amount
from raw_events
where _ingest_seq = (select max(_ingest_seq) from raw_events)
group by customer_id, cast(event_time as date)
"""


def _read_compiled(target_dir: Path) -> str:
    path = target_dir / "run" / "mergeagain_probe" / "models" / "probe_model.sql"
    if not path.exists():
        return ""
    text = path.read_text(encoding="utf-8").strip()
    # dbt appends a timestamp to temporary relation names; strip it so the
    # checked-in probe report is deterministic.
    return re.sub(r"__dbt_tmp\d+", "__dbt_tmp", text)


def run_probe_case(case: dict[str, Any], runtime_dir: str | Path) -> dict[str, Any]:
    root = (Path(runtime_dir) / "probe" / case["name"]).resolve()
    if root.exists():
        shutil.rmtree(root)
    project = root / "project"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text(PROJECT_YML, encoding="utf-8")
    (project / "profiles.yml").write_text(PROFILES_YML, encoding="utf-8")
    sql = COMPOSITE_SQL if case.get("composite") else LATEST_BATCH_SQL
    (project / "models" / "probe_model.sql").write_text(
        _case_config(case["strategy"], case["unique_key"]) + sql, encoding="utf-8"
    )
    db_path = root / "probe.duckdb"
    con = _connect(db_path)
    con.execute(
        "create table raw_events(id integer, customer_id integer, amount integer, "
        "event_time timestamp, _ingest_seq integer)"
    )
    con.execute(
        "insert into raw_events values (1, 1, 10, timestamp '2024-01-01 10:00:00', 1)"
    )
    con.close()
    base_args = [
        "run",
        "--select",
        "probe_model",
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(project),
        "--target-path",
        str(root / "target"),
        "--log-path",
        str(root / "logs"),
        "--no-partial-parse",
        "--no-version-check",
        "--no-send-anonymous-usage-stats",
        "--log-level",
        "none",
    ]
    steps: list[dict[str, Any]] = []
    ok, err = invoke_dbt(base_args, db_path)
    steps.append({"step": "initial_load", "success": ok, "error": err})
    rows_after_steps: list[list[list[Any]]] = []
    con = _connect(db_path)
    rows_after_steps.append([jsonable(list(r)) for r in con.execute("select * from main.probe_model order by all").fetchall()])
    con.close()
    next_id = 2
    seq = 1
    for keys in [case["batch_2_keys"]]:
        seq += 1
        ops = []
        con = _connect(db_path)
        for kind in keys:
            if kind == "existing":
                customer = 1
            else:
                customer = 2
            amount = 10 * next_id
            con.execute(
                "insert into raw_events values (?, ?, ?, timestamp '2024-01-01 10:00:00', ?)",
                [next_id, customer, amount, seq],
            )
            ops.append({"id": next_id, "customer_id": customer, "amount": amount, "_ingest_seq": seq})
            next_id += 1
        con.close()
        ok, err = invoke_dbt(base_args, db_path)
        steps.append({"step": "incremental_batch", "ops": ops, "success": ok, "error": err})
        if ok:
            con = _connect(db_path)
            rows_after_steps.append(
                [jsonable(list(r)) for r in con.execute("select * from main.probe_model order by all").fetchall()]
            )
            con.close()
    compiled = _read_compiled(root / "target")
    result = {
        "name": case["name"],
        "description": case["description"],
        "strategy": case["strategy"],
        "unique_key": case["unique_key"],
        "steps": steps,
        "rows_after_each_successful_step": rows_after_steps,
        "compiled_sql": compiled,
    }
    shutil.rmtree(root, ignore_errors=True)
    return result


def run_adapter_probe(runtime_dir: str | Path = ".runtime") -> dict[str, Any]:
    cases = [run_probe_case(case, runtime_dir) for case in PROBE_CASES]
    return {
        "engine": engine_versions(),
        "cases": cases,
    }
