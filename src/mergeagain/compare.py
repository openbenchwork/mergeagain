"""Relation comparison under an explicit equivalence contract.

Comparison is pure Python over fetched rows so it can be unit-tested without a
database.  The executor fetches ``SELECT *`` from the incremental relation and
its full-rebuild twin and passes the rows here.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Iterable

from .models import EquivalenceContract, jsonable

MAX_SAMPLE = 20


@dataclass
class ComparisonResult:
    equal: bool
    signature: str
    summary: str
    inc_rows: int
    full_rows: int
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "equal": self.equal,
            "signature": self.signature,
            "summary": self.summary,
            "inc_rows": self.inc_rows,
            "full_rows": self.full_rows,
            "details": jsonable(self.details),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ComparisonResult:
        return cls(
            equal=bool(raw["equal"]),
            signature=str(raw["signature"]),
            summary=str(raw["summary"]),
            inc_rows=int(raw["inc_rows"]),
            full_rows=int(raw["full_rows"]),
            details=dict(raw.get("details", {})),
        )


def _sample_rows(counter: Counter, limit: int = MAX_SAMPLE) -> list[list[Any]]:
    out: list[list[Any]] = []
    for row in sorted(counter.keys(), key=lambda r: tuple(repr(v) for v in r)):
        count = counter[row]
        for _ in range(min(count, limit - len(out))):
            out.append(list(jsonable(row)))
        if len(out) >= limit:
            break
    return out


def _row_sort_key(row: Iterable[Any]) -> tuple[str, ...]:
    return tuple(repr(v) for v in row)


def compare_rows(
    inc_rows: list[tuple[Any, ...]],
    full_rows: list[tuple[Any, ...]],
    columns: list[str],
    contract: EquivalenceContract,
) -> ComparisonResult:
    """Compare two row lists (same column order) under ``contract``."""
    inc_rows = [tuple(r) for r in inc_rows]
    full_rows = [tuple(r) for r in full_rows]
    col_index = {c: i for i, c in enumerate(columns)}
    for key in list(contract.key) + list(contract.ignore_columns):
        if key not in col_index:
            raise ValueError(f"equivalence column {key!r} not present in relation columns {columns}")
    if contract.mode == "exact":
        if contract.ignore_columns:
            raise ValueError("ignore_columns is only supported with mode 'keyed'")
        return _compare_exact(inc_rows, full_rows, columns)
    if contract.mode == "keyed":
        return _compare_keyed(inc_rows, full_rows, columns, contract)
    raise ValueError(f"unknown equivalence mode {contract.mode!r}")


def _compare_exact(
    inc_rows: list[tuple[Any, ...]],
    full_rows: list[tuple[Any, ...]],
    columns: list[str],
) -> ComparisonResult:
    inc_counter = Counter(inc_rows)
    full_counter = Counter(full_rows)
    if inc_counter == full_counter:
        return ComparisonResult(
            equal=True,
            signature="equal",
            summary=f"row multisets match ({len(inc_rows)} rows)",
            inc_rows=len(inc_rows),
            full_rows=len(full_rows),
            details={"missing_count": 0, "extra_count": 0},
        )
    missing = full_counter - inc_counter
    extra = inc_counter - full_counter
    missing_n = sum(missing.values())
    extra_n = sum(extra.values())
    if missing and not extra:
        signature = "missing_rows"
    elif extra and not missing:
        signature = "extra_rows"
    else:
        signature = "row_mismatch"
    summary = (
        f"row multisets differ: {missing_n} missing row(s) from incremental result, "
        f"{extra_n} extra row(s) in incremental result"
    )
    return ComparisonResult(
        equal=False,
        signature=signature,
        summary=summary,
        inc_rows=len(inc_rows),
        full_rows=len(full_rows),
        details={
            "missing_count": missing_n,
            "extra_count": extra_n,
            "missing": _sample_rows(missing),
            "extra": _sample_rows(extra),
            "columns": columns,
        },
    )


def _compare_keyed(
    inc_rows: list[tuple[Any, ...]],
    full_rows: list[tuple[Any, ...]],
    columns: list[str],
    contract: EquivalenceContract,
) -> ComparisonResult:
    key_idx = [columns.index(k) for k in contract.key]
    ignored = set(contract.ignore_columns)
    value_idx = [i for i, c in enumerate(columns) if c not in ignored]
    compare_idx = [i for i in value_idx if i not in key_idx]

    def group(rows: list[tuple[Any, ...]]) -> dict[tuple[Any, ...], list[tuple[Any, ...]]]:
        grouped: dict[tuple[Any, ...], list[tuple[Any, ...]]] = {}
        for row in rows:
            k = tuple(row[i] for i in key_idx)
            grouped.setdefault(k, []).append(tuple(row[i] for i in value_idx))
        return grouped

    inc_g = group(inc_rows)
    full_g = group(full_rows)
    inc_dups = {k: len(v) for k, v in inc_g.items() if len(v) > 1}
    full_dups = {k: len(v) for k, v in full_g.items() if len(v) > 1}
    if inc_dups or full_dups:
        return ComparisonResult(
            equal=False,
            signature="duplicate_keys",
            summary=(
                f"key multiplicity violation for key {contract.key}: "
                f"{len(inc_dups)} duplicate key(s) in incremental, {len(full_dups)} in full rebuild"
            ),
            inc_rows=len(inc_rows),
            full_rows=len(full_rows),
            details={
                "duplicate_keys_incremental": _dup_details(inc_dups, contract.key),
                "duplicate_keys_full": _dup_details(full_dups, contract.key),
                "key_columns": list(contract.key),
            },
        )

    missing_keys = sorted(set(full_g) - set(inc_g), key=_row_sort_key)
    extra_keys = sorted(set(inc_g) - set(full_g), key=_row_sort_key)
    changed: list[dict[str, Any]] = []
    for k in sorted(set(inc_g) & set(full_g), key=_row_sort_key):
        inc_vals = inc_g[k]
        full_vals = full_g[k]
        if inc_vals != full_vals:
            changed.append(
                {
                    "key": jsonable(dict(zip(contract.key, k))),
                    "incremental": [jsonable(v) for v in inc_vals[0]],
                    "full": [jsonable(v) for v in full_vals[0]],
                    "incremental_other_columns": [columns[i] for i in compare_idx],
                    "full_other_columns": [columns[i] for i in compare_idx],
                }
            )
    if not missing_keys and not extra_keys and not changed:
        return ComparisonResult(
            equal=True,
            signature="equal",
            summary=f"keyed values match ({len(inc_rows)} rows, {len(inc_g)} keys)",
            inc_rows=len(inc_rows),
            full_rows=len(full_rows),
            details={"missing_keys": 0, "extra_keys": 0, "changed_keys": 0},
        )
    if changed and not missing_keys and not extra_keys:
        signature = "changed_values"
    elif missing_keys and not extra_keys and not changed:
        signature = "missing_rows"
    elif extra_keys and not missing_keys and not changed:
        signature = "extra_rows"
    else:
        signature = "key_mismatch"
    summary = (
        f"keyed comparison differs on key {contract.key}: "
        f"{len(missing_keys)} key(s) missing, {len(extra_keys)} extra, {len(changed)} changed"
    )
    return ComparisonResult(
        equal=False,
        signature=signature,
        summary=summary,
        inc_rows=len(inc_rows),
        full_rows=len(full_rows),
        details={
            "missing_keys": len(missing_keys),
            "extra_keys": len(extra_keys),
            "changed_keys": len(changed),
            "missing_key_values": [jsonable(list(k)) for k in missing_keys[:MAX_SAMPLE]],
            "extra_key_values": [jsonable(list(k)) for k in extra_keys[:MAX_SAMPLE]],
            "changed": changed[:MAX_SAMPLE],
            "key_columns": list(contract.key),
            "ignored_columns": list(contract.ignore_columns),
            "columns": columns,
        },
    )


def _dup_details(dups: dict[tuple[Any, ...], int], key_cols: list[str]) -> list[dict[str, Any]]:
    out = []
    for k in sorted(dups, key=_row_sort_key)[:MAX_SAMPLE]:
        out.append({"key": jsonable(dict(zip(key_cols, k))), "rows": dups[k]})
    return out
