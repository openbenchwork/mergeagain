"""Render a disposable dbt project for one fixture.

Every fixture becomes two dbt models in the same throw-away project:

* ``<fixture_id>`` -- the incremental model under test (strategy from fixture).
* ``<fixture_id>__full`` -- a table model with the same SELECT body, rendered
  with ``is_incremental() == False`` and rebuilt from the current source state
  on every dbt invocation.  This is the fresh full-rebuild reference table.

Both models run in a single ``dbt run`` invocation per batch, against one
disposable DuckDB database.
"""

from __future__ import annotations

from pathlib import Path

from .models import Fixture

DBT_PROJECT_YML = """\
name: mergeagain_fixtures
version: "1.0.0"
config-version: 2
profile: mergeagain
model-paths: ["models"]
target-path: "target"
log-path: "logs"
clean-targets: ["target", "logs"]
"""

# DuckDB is limited to one thread and 1 GB per active database.  Scenarios may
# run with two workers, staying within the two-thread project envelope.
DBT_PROFILES_YML = """\
mergeagain:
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


def full_model_name(fixture_id: str) -> str:
    return f"{fixture_id}__full"


def config_header(fixture: Fixture) -> str:
    parts = [
        f"materialized='{fixture.materialization}'",
        f"incremental_strategy='{fixture.strategy}'",
    ]
    if fixture.unique_key is not None:
        if len(fixture.unique_key) == 1:
            parts.append(f"unique_key='{fixture.unique_key[0]}'")
        else:
            cols = ", ".join(f"'{c}'" for c in fixture.unique_key)
            parts.append(f"unique_key=[{cols}]")
    if fixture.post_hook:
        escaped = fixture.post_hook.replace('"', '\\"')
        parts.append(f'post_hook="{escaped}"')
    return "{{ config(" + ", ".join(parts) + ") }}\n"


def render_incremental_model(fixture: Fixture) -> str:
    return config_header(fixture) + fixture.model_sql


def render_full_model(fixture: Fixture) -> str:
    return "{{ config(materialized='table') }}\n" + fixture.model_sql


def write_project(project_dir: Path, fixture: Fixture) -> None:
    models = project_dir / "models"
    models.mkdir(parents=True, exist_ok=True)
    (project_dir / "dbt_project.yml").write_text(DBT_PROJECT_YML, encoding="utf-8")
    (project_dir / "profiles.yml").write_text(DBT_PROFILES_YML, encoding="utf-8")
    (models / f"{fixture.id}.sql").write_text(
        render_incremental_model(fixture), encoding="utf-8"
    )
    (models / f"{full_model_name(fixture.id)}.sql").write_text(
        render_full_model(fixture), encoding="utf-8"
    )
