"""Core data model, loading and validation for MergeAgain fixtures and histories."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any

import yaml

ID_RE = re.compile(r"^[a-z][a-z0-9_]{2,63}$")

SUPPORTED_TYPES: dict[str, str] = {
    "integer": "INTEGER",
    "bigint": "BIGINT",
    "double": "DOUBLE",
    "varchar": "VARCHAR",
    "boolean": "BOOLEAN",
    "timestamp": "TIMESTAMP",
    "date": "DATE",
}

STRATEGIES = ("append", "delete+insert", "merge")
MODES = ("exact", "keyed")
RETENTIONS = ("none", "declared_history")
RESERVED_COLUMNS = {"_ingest_seq"}


class FixtureError(ValueError):
    """Raised when a fixture or history specification is invalid."""

    def __init__(self, errors: list[str] | str):
        if isinstance(errors, str):
            errors = [errors]
        self.errors = list(errors)
        super().__init__("; ".join(self.errors))


def coerce_value(col_type: str, value: Any) -> Any:
    """Coerce a YAML/JSON scalar into the Python value DuckDB expects."""
    if col_type in ("integer", "bigint"):
        if isinstance(value, bool):
            raise ValueError(f"boolean is not valid for {col_type}")
        return int(value)
    if col_type == "double":
        return float(value)
    if col_type == "boolean":
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            low = value.strip().lower()
            if low in ("true", "false"):
                return low == "true"
        raise ValueError(f"invalid boolean {value!r}")
    if col_type == "timestamp":
        if isinstance(value, dt.datetime):
            return value.replace(tzinfo=None)
        if isinstance(value, dt.date):
            return dt.datetime(value.year, value.month, value.day)
        if isinstance(value, str):
            text = value.strip().replace("T", " ")
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                try:
                    return dt.datetime.strptime(text, fmt)
                except ValueError:
                    continue
        raise ValueError(f"invalid timestamp {value!r}")
    if col_type == "date":
        if isinstance(value, dt.datetime):
            return value.date()
        if isinstance(value, dt.date):
            return value
        if isinstance(value, str):
            return dt.date.fromisoformat(value.strip())
        raise ValueError(f"invalid date {value!r}")
    if col_type == "varchar":
        if value is None:
            return None
        return str(value)
    raise ValueError(f"unsupported column type {col_type!r}")


def coerce_row(columns: tuple[Column, ...], raw: dict[str, Any]) -> dict[str, Any]:
    return {c.name: coerce_value(c.type, raw[c.name]) for c in columns}


def coerce_history(dataset: Dataset, history: History) -> History:
    """Validate and type-coerce an explicit history against a dataset."""
    col_names = {c.name for c in dataset.columns}
    key_names = set(dataset.key)
    out: list[Batch] = []
    for bi, batch in enumerate(history.batches, start=1):
        if not batch.ops:
            raise FixtureError(f"batch {bi} has no operations")
        ops: list[Op] = []
        for op in batch.ops:
            if op.op == "upsert":
                if op.row is None or set(op.row.keys()) != col_names:
                    raise FixtureError(f"batch {bi} upsert row does not match dataset columns")
                ops.append(Op("upsert", row=coerce_row(tuple(dataset.columns), op.row)))
            elif op.op == "delete":
                if op.key is None or set(op.key.keys()) != key_names:
                    raise FixtureError(f"batch {bi} delete key does not match dataset key")
                key = {}
                for k in dataset.key:
                    key[k] = coerce_value(dataset.column(k).type, op.key[k])
                ops.append(Op("delete", key=key))
            else:
                raise FixtureError(f"batch {bi} has unknown op {op.op!r}")
        out.append(Batch(ops))
    return History(out)


def jsonable(value: Any) -> Any:
    """Convert values from DuckDB/Python into JSON/YAML-friendly scalars."""
    if isinstance(value, dt.datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, float) and value != value:  # NaN
        return "NaN"
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    return value


def canonical_json(obj: Any) -> str:
    return json.dumps(jsonable(obj), sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class Column:
    name: str
    type: str


@dataclass
class Op:
    """A single source change delivered in a batch.

    ``upsert`` replaces the row with the same source key (or inserts it).
    ``delete`` physically removes the row with the given source key.
    """

    op: str
    row: dict[str, Any] | None = None
    key: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        if self.op == "upsert":
            return {"op": "upsert", "row": jsonable(self.row or {})}
        return {"op": "delete", "key": jsonable(self.key or {})}

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Op:
        op = raw.get("op")
        if op == "upsert":
            return cls("upsert", row=dict(raw["row"]))
        if op == "delete":
            return cls("delete", key=dict(raw["key"]))
        raise FixtureError(f"unknown op {op!r}")


@dataclass
class Batch:
    ops: list[Op]

    def to_dict(self) -> dict[str, Any]:
        return {"ops": [o.to_dict() for o in self.ops]}


@dataclass
class History:
    """An arrival history. Batch 1 (index 0) is the initial source load."""

    batches: list[Batch]

    def normalize(self) -> History:
        return History([Batch(list(b.ops)) for b in self.batches if b.ops])

    def total_ops(self) -> int:
        return sum(len(b.ops) for b in self.batches)

    def to_dict(self) -> dict[str, Any]:
        return {"batches": [b.to_dict() for b in self.batches]}

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> History:
        batches = raw.get("batches")
        if not isinstance(batches, list):
            raise FixtureError("history.batches must be a list")
        out: list[Batch] = []
        for b in batches:
            if not isinstance(b, dict) or not isinstance(b.get("ops"), list):
                raise FixtureError("each history batch must be a mapping with an 'ops' list")
            out.append(Batch([Op.from_dict(o) for o in b["ops"]]))
        return cls(out)

    def canonical(self) -> str:
        return canonical_json(self.to_dict())


@dataclass(frozen=True)
class HistorySpec:
    generator: str
    seed: int = 0
    batches: int = 4
    params: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "generator": self.generator,
            "seed": self.seed,
            "batches": self.batches,
            "params": dict(self.params),
        }

    def label(self) -> str:
        detail = f"{self.generator}, batches={self.batches}, seed={self.seed}"
        if self.params:
            detail += ", params=" + canonical_json(self.params)
        return detail


@dataclass
class EquivalenceContract:
    mode: str = "exact"
    key: list[str] = field(default_factory=list)
    ignore_columns: list[str] = field(default_factory=list)
    retention: str = "none"
    justification: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "key": list(self.key),
            "ignore_columns": list(self.ignore_columns),
            "retention": self.retention,
            "justification": self.justification,
        }


@dataclass
class Dataset:
    columns: list[Column]
    key: list[str]
    rows: list[dict[str, Any]]

    def column(self, name: str) -> Column:
        for col in self.columns:
            if col.name == name:
                return col
        raise KeyError(name)

    def has_column(self, name: str) -> bool:
        return any(c.name == name for c in self.columns)

    def key_of(self, row: dict[str, Any]) -> tuple[Any, ...]:
        return tuple(row[k] for k in self.key)

    def to_dict(self) -> dict[str, Any]:
        return {
            "columns": [{"name": c.name, "type": c.type} for c in self.columns],
            "key": list(self.key),
            "rows": [jsonable(dict(r)) for r in self.rows],
        }


@dataclass
class Fixture:
    id: str
    title: str
    kind: str
    failure_pattern: str
    strategy: str
    unique_key: list[str] | None
    equivalence: EquivalenceContract
    dataset: Dataset
    histories: list[HistorySpec] = field(default_factory=list)
    explicit_history: History | None = None
    model_sql: str = ""
    materialization: str = "incremental"
    history_retaining: bool = False
    post_hook: str = ""
    notes: str = ""
    observed: dict[str, Any] = field(default_factory=dict)
    source_path: str | None = None

    def all_history_specs(self) -> list[HistorySpec]:
        return list(self.histories)

    def fingerprint(self) -> str:
        payload = {
            "id": self.id,
            "strategy": self.strategy,
            "unique_key": self.unique_key,
            "materialization": self.materialization,
            "model_sql": self.model_sql,
            "post_hook": self.post_hook,
            "equivalence": self.equivalence.to_dict(),
            "dataset": self.dataset.to_dict(),
        }
        return sha256_text(canonical_json(payload))[:16]

    def to_dict(self, include_histories: bool = True) -> dict[str, Any]:
        out: dict[str, Any] = {
            "id": self.id,
            "title": self.title,
            "kind": self.kind,
            "failure_pattern": self.failure_pattern,
            "strategy": self.strategy,
            "materialization": self.materialization,
            "unique_key": self.unique_key,
            "history_retaining": self.history_retaining,
            "equivalence": self.equivalence.to_dict(),
            "dataset": self.dataset.to_dict(),
            "model": self.model_sql,
        }
        if include_histories:
            if self.explicit_history is not None:
                out["history"] = self.explicit_history.to_dict()
            else:
                out["histories"] = [h.to_dict() for h in self.histories]
        if self.post_hook:
            out["post_hook"] = self.post_hook
        if self.notes:
            out["notes"] = self.notes
        if self.observed:
            out["observed"] = jsonable(self.observed)
        return out


def _parse_unique_key(raw: Any, errors: list[str]) -> list[str] | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        if not raw.strip():
            errors.append("unique_key must not be empty")
            return None
        return [raw.strip()]
    if isinstance(raw, list):
        if not raw or not all(isinstance(k, str) and k.strip() for k in raw):
            errors.append("unique_key list must contain non-empty column names")
            return None
        if len(set(raw)) != len(raw):
            errors.append("unique_key contains duplicate columns")
            return None
        return [k.strip() for k in raw]
    errors.append("unique_key must be a string, a list of strings, or null")
    return None


def parse_equivalence(raw: Any, history_retaining: bool, errors: list[str]) -> EquivalenceContract:
    if not isinstance(raw, dict):
        errors.append(
            "equivalence contract is required: models must declare equivalence (mode, key, retention)"
        )
        return EquivalenceContract()
    mode = raw.get("mode")
    if mode not in MODES:
        errors.append(f"equivalence.mode must be one of {MODES}, got {mode!r}")
    key_raw = raw.get("key", [])
    if isinstance(key_raw, str):
        key = [key_raw]
    elif isinstance(key_raw, list):
        key = list(key_raw)
    else:
        errors.append("equivalence.key must be a list of column names")
        key = []
    if mode == "keyed" and not key:
        errors.append("equivalence.key is required when mode is 'keyed'")
    ignore = raw.get("ignore_columns", [])
    if ignore is None:
        ignore = []
    if not isinstance(ignore, list) or not all(isinstance(c, str) and c for c in ignore):
        errors.append("equivalence.ignore_columns must be a list of column names")
        ignore = []
    if len(set(ignore)) != len(ignore):
        errors.append("equivalence.ignore_columns contains duplicates")
    if set(ignore) & set(key):
        errors.append("equivalence.ignore_columns must not include key columns")
    retention = raw.get("retention", "none")
    if retention not in RETENTIONS:
        errors.append(f"equivalence.retention must be one of {RETENTIONS}, got {retention!r}")
    justification = raw.get("justification") or ""
    if not isinstance(justification, str):
        errors.append("equivalence.justification must be a string")
        justification = ""
    justification = justification.strip()
    if retention == "declared_history":
        if not history_retaining:
            errors.append(
                "equivalence.retention 'declared_history' requires history_retaining: true on the fixture"
            )
        if mode != "keyed":
            errors.append(
                "history-retaining models require an explicit keyed equivalence contract (mode: keyed)"
            )
        if not justification:
            errors.append(
                "history-retaining models require a non-empty equivalence.justification"
            )
    elif history_retaining:
        errors.append(
            "history_retaining: true requires equivalence.retention: declared_history with justification"
        )
    if ignore and not justification:
        errors.append("equivalence.ignore_columns requires a non-empty justification")
    return EquivalenceContract(
        mode=mode if isinstance(mode, str) else "exact",
        key=key,
        ignore_columns=ignore,
        retention=retention if isinstance(retention, str) else "none",
        justification=justification,
    )


def parse_dataset(raw: Any, errors: list[str]) -> Dataset:
    if not isinstance(raw, dict):
        errors.append("dataset is required")
        return Dataset([], [], [])
    raw_cols = raw.get("columns")
    cols: list[Column] = []
    if not isinstance(raw_cols, list) or not raw_cols:
        errors.append("dataset.columns must be a non-empty list")
    else:
        seen: set[str] = set()
        for c in raw_cols:
            if not isinstance(c, dict) or not isinstance(c.get("name"), str):
                errors.append("each dataset column needs a string name")
                continue
            name = c["name"]
            ctype = c.get("type")
            if name in RESERVED_COLUMNS:
                errors.append(f"dataset column {name!r} is reserved for harness metadata")
            if name in seen:
                errors.append(f"duplicate dataset column {name!r}")
            seen.add(name)
            if ctype not in SUPPORTED_TYPES:
                errors.append(f"column {name!r} has unsupported type {ctype!r}")
                continue
            cols.append(Column(name, ctype))
    col_names = {c.name for c in cols}
    key_raw = raw.get("key")
    if isinstance(key_raw, str):
        key = [key_raw]
    elif isinstance(key_raw, list) and key_raw:
        key = list(key_raw)
    else:
        errors.append("dataset.key must be a non-empty list of column names")
        key = []
    for k in key:
        if k not in col_names:
            errors.append(f"dataset.key column {k!r} is not in dataset.columns")
    rows_raw = raw.get("rows")
    rows: list[dict[str, Any]] = []
    if not isinstance(rows_raw, list) or not rows_raw:
        errors.append("dataset.rows must be a non-empty list")
        rows_raw = []
    row_keys: set[tuple[Any, ...]] = set()
    for i, raw_row in enumerate(rows_raw):
        if not isinstance(raw_row, dict):
            errors.append(f"dataset.rows[{i}] must be a mapping")
            continue
        if set(raw_row.keys()) != col_names:
            missing = sorted(col_names - set(raw_row.keys()))
            extra = sorted(set(raw_row.keys()) - col_names)
            errors.append(f"dataset.rows[{i}] column mismatch (missing={missing}, extra={extra})")
            continue
        try:
            row = coerce_row(tuple(cols), raw_row)
        except (ValueError, TypeError) as exc:
            errors.append(f"dataset.rows[{i}] invalid value: {exc}")
            continue
        if key:
            rk = tuple(row[k] for k in key)
            if rk in row_keys:
                errors.append(f"dataset.rows[{i}] duplicates source key {rk!r}")
            row_keys.add(rk)
        rows.append(row)
    return Dataset(cols, key, rows)


def parse_history_spec(raw: Any, errors: list[str], idx: int) -> HistorySpec | None:
    if not isinstance(raw, dict):
        errors.append(f"histories[{idx}] must be a mapping")
        return None
    generator = raw.get("generator")
    if not isinstance(generator, str) or not generator:
        errors.append(f"histories[{idx}].generator is required")
        return None
    seed = raw.get("seed", 0)
    if isinstance(seed, bool) or not isinstance(seed, int):
        errors.append(f"histories[{idx}].seed must be an integer")
        seed = 0
    batches = raw.get("batches", 4)
    if isinstance(batches, bool) or not isinstance(batches, int) or batches < 2:
        errors.append(f"histories[{idx}].batches must be an integer >= 2")
        batches = 4
    params = raw.get("params", {}) or {}
    if not isinstance(params, dict):
        errors.append(f"histories[{idx}].params must be a mapping")
        params = {}
    return HistorySpec(generator=generator, seed=seed, batches=batches, params=dict(params))


def parse_fixture_dict(raw: Any, source_path: str | None = None) -> Fixture:
    errors: list[str] = []
    if not isinstance(raw, dict):
        raise FixtureError("fixture must be a YAML mapping")
    fixture_id = raw.get("id")
    if not isinstance(fixture_id, str) or not ID_RE.match(fixture_id):
        errors.append(f"id must match {ID_RE.pattern}, got {fixture_id!r}")
        fixture_id = fixture_id if isinstance(fixture_id, str) else "invalid_id"
    title = raw.get("title")
    if not isinstance(title, str) or not title.strip():
        errors.append("title is required")
        title = ""
    kind = raw.get("kind")
    if kind not in ("defective", "control"):
        errors.append("kind must be 'defective' or 'control'")
    failure_pattern = raw.get("failure_pattern")
    if not isinstance(failure_pattern, str) or not failure_pattern.strip():
        errors.append("failure_pattern is required (use 'none' for controls)")
        failure_pattern = ""
    strategy = raw.get("strategy")
    if strategy not in STRATEGIES:
        errors.append(f"strategy must be one of {STRATEGIES}, got {strategy!r}")
        strategy = "append"
    materialization = raw.get("materialization", "incremental")
    if materialization != "incremental":
        errors.append("materialization must be 'incremental'")
    unique_key = _parse_unique_key(raw.get("unique_key"), errors)
    history_retaining = raw.get("history_retaining", False)
    if not isinstance(history_retaining, bool):
        errors.append("history_retaining must be a boolean")
        history_retaining = False
    equivalence = parse_equivalence(raw.get("equivalence"), history_retaining, errors)
    dataset = parse_dataset(raw.get("dataset"), errors)
    model_sql = raw.get("model")
    if not isinstance(model_sql, str) or not model_sql.strip():
        errors.append("model SQL is required")
        model_sql = ""
    else:
        if "{{ config(" in model_sql or "{% config(" in model_sql:
            errors.append("model SQL must not declare its own config(); strategy/unique_key come from fixture")
        if "select" not in model_sql.lower():
            errors.append("model SQL must contain a SELECT statement")
    histories: list[HistorySpec] = []
    explicit_history: History | None = None
    has_specs = "histories" in raw and raw["histories"] is not None
    has_explicit = "history" in raw and raw["history"] is not None
    if has_specs and has_explicit:
        errors.append("fixture must define either histories or history, not both")
    elif has_explicit:
        try:
            explicit_history = History.from_dict(raw["history"])
            if not explicit_history.batches:
                errors.append("history.batches must not be empty")
        except (FixtureError, KeyError, TypeError) as exc:
            errors.append(f"invalid history: {exc}")
    elif has_specs:
        if not isinstance(raw["histories"], list) or not raw["histories"]:
            errors.append("histories must be a non-empty list")
        else:
            for i, h in enumerate(raw["histories"]):
                spec = parse_history_spec(h, errors, i)
                if spec is not None:
                    histories.append(spec)
    else:
        errors.append("fixture must define histories (generator specs) or an explicit history")
    notes = raw.get("notes") or ""
    if not isinstance(notes, str):
        errors.append("notes must be a string")
        notes = ""
    post_hook = raw.get("post_hook") or ""
    if not isinstance(post_hook, str):
        errors.append("post_hook must be a string")
        post_hook = ""
    observed = raw.get("observed") or {}
    if not isinstance(observed, dict):
        errors.append("observed must be a mapping")
        observed = {}
    if explicit_history is not None and not errors:
        try:
            explicit_history = coerce_history(dataset, explicit_history)
        except (FixtureError, KeyError, ValueError) as exc:
            errors.append(f"invalid history: {exc}")
    if errors:
        prefix = f"{source_path}: " if source_path else ""
        raise FixtureError([prefix + e for e in errors])
    return Fixture(
        id=fixture_id,
        title=title,
        kind=kind,
        failure_pattern=failure_pattern,
        strategy=strategy,
        unique_key=unique_key,
        equivalence=equivalence,
        dataset=dataset,
        histories=histories,
        explicit_history=explicit_history,
        model_sql=model_sql.strip() + "\n",
        materialization=materialization,
        history_retaining=history_retaining,
        post_hook=post_hook.strip(),
        notes=notes,
        observed=observed,
        source_path=source_path,
    )


def load_fixture_file(path) -> Fixture:
    from pathlib import Path

    p = Path(path)
    try:
        raw = yaml.safe_load(p.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise FixtureError(f"{p}: invalid YAML: {exc}") from exc
    return parse_fixture_dict(raw, source_path=str(p))


def load_fixtures(paths: list[str]) -> list[Fixture]:
    """Load fixtures from files or directories of *.yaml/*.yml files."""
    from pathlib import Path

    files: list[Path] = []
    for raw in paths:
        p = Path(raw)
        if p.is_dir():
            files.extend(sorted(list(p.glob("*.yaml")) + list(p.glob("*.yml"))))
        elif p.is_file():
            files.append(p)
        else:
            raise FixtureError(f"fixture path not found: {p}")
    if not files:
        raise FixtureError("no fixture files found")
    fixtures: list[Fixture] = []
    errors: list[str] = []
    seen: dict[str, str] = {}
    for f in files:
        try:
            fx = load_fixture_file(f)
        except FixtureError as exc:
            errors.extend(exc.errors)
            continue
        if fx.id in seen:
            errors.append(f"duplicate fixture id {fx.id!r} in {f} and {seen[fx.id]}")
        seen[fx.id] = str(f)
        fixtures.append(fx)
    if errors:
        raise FixtureError(errors)
    return fixtures


def dump_fixture_yaml(fixture: Fixture, history: History | None = None) -> str:
    """Serialize a fixture (optionally with an explicit minimal history) to YAML."""
    data = fixture.to_dict(include_histories=False)
    if history is not None:
        data["history"] = history.to_dict()
    elif fixture.explicit_history is not None:
        data["history"] = fixture.explicit_history.to_dict()
    else:
        data["histories"] = [h.to_dict() for h in fixture.histories]

    class _Dumper(yaml.SafeDumper):
        pass

    def _str_representer(dumper, value):
        if "\n" in value:
            return dumper.represent_scalar("tag:yaml.org,2002:str", value, style="|")
        return dumper.represent_scalar("tag:yaml.org,2002:str", value)

    _Dumper.add_representer(str, _str_representer)
    return yaml.dump(
        jsonable(data),
        Dumper=_Dumper,
        sort_keys=False,
        default_flow_style=False,
        allow_unicode=False,
        width=110,
    )
