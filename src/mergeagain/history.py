"""Deterministic arrival-history generators.

A history is a list of batches (1-based in reports).  Batch 1 is the initial
source load; later batches deliver upserts and physical deletes.  Each batch is
atomic from the model's point of view: the harness applies all of its operations
to the source table and then runs the dbt models once.
"""

from __future__ import annotations

import copy
import datetime as dt
import random
from typing import Any, Callable

from .models import Batch, Dataset, Fixture, FixtureError, History, HistorySpec, Op

GENERATORS = (
    "chronological",
    "late_arrival",
    "equal_timestamps",
    "duplicate_batch",
    "correction",
    "key_change",
    "soft_delete",
    "hard_delete",
    "mixed",
)


def _row_key_value(dataset: Dataset, row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row[k] for k in dataset.key)


def op_key_of_row(dataset: Dataset, row: dict[str, Any]) -> dict[str, Any]:
    return {k: row[k] for k in dataset.key}


def upsert_op(row: dict[str, Any]) -> Op:
    return Op("upsert", row=copy.deepcopy(row))


def delete_op(dataset: Dataset, row: dict[str, Any]) -> Op:
    return Op("delete", key=op_key_of_row(dataset, row))


def apply_ops_with_key(
    state: dict[tuple[Any, ...], dict[str, Any]],
    ops: list[Op],
    key_cols: list[str],
) -> None:
    for op in ops:
        if op.op == "upsert":
            assert op.row is not None
            state[tuple(op.row[k] for k in key_cols)] = copy.deepcopy(op.row)
        elif op.op == "delete":
            assert op.key is not None
            state.pop(tuple(op.key[k] for k in key_cols), None)
        else:
            raise ValueError(f"unknown op {op.op!r}")


def state_after_batch(fixture: Fixture, history: History, batch_index: int) -> dict[tuple[Any, ...], dict[str, Any]]:
    """Return the source state after 1-based batch ``batch_index``."""
    state: dict[tuple[Any, ...], dict[str, Any]] = {}
    for batch in history.batches[:batch_index]:
        apply_ops_with_key(state, batch.ops, fixture.dataset.key)
    return state


def _chunk_even(items: list, n: int) -> list[list]:
    if not items:
        return []
    n = max(1, min(n, len(items)))
    q, r = divmod(len(items), n)
    sizes = [q + (1 if i < r else 0) for i in range(n)]
    chunks: list[list] = []
    pos = 0
    for size in sizes:
        chunks.append(items[pos : pos + size])
        pos += size
    return chunks


def _require_column(dataset: Dataset, name: str, generator: str) -> None:
    if not dataset.has_column(name):
        raise FixtureError(
            f"generator {generator!r} requires column {name!r} in dataset.columns"
        )


def _time_col(spec: HistorySpec) -> str:
    return str(spec.params.get("time_column", "event_time"))


def _sorted_rows(fixture: Fixture, spec: HistorySpec) -> tuple[list[dict[str, Any]], str]:
    time_col = _time_col(spec)
    _require_column(fixture.dataset, time_col, spec.generator)
    ds = fixture.dataset
    rows = sorted(ds.rows, key=lambda r: (r[time_col], _row_key_value(ds, r)))
    return rows, time_col


def _target_row(fixture: Fixture, params: dict[str, Any]) -> dict[str, Any]:
    idx = int(params.get("target_row", 0))
    rows = fixture.dataset.rows
    if idx < 0 or idx >= len(rows):
        raise FixtureError(f"target_row index {idx} out of range for dataset with {len(rows)} rows")
    return rows[idx]


def _shift_time(row: dict[str, Any], time_col: str, days: int, mode: str) -> None:
    if mode == "same":
        return
    value = row[time_col]
    if isinstance(value, dt.datetime):
        row[time_col] = value + dt.timedelta(days=days)
    elif isinstance(value, dt.date):
        row[time_col] = value + dt.timedelta(days=days)
    else:
        raise FixtureError(f"cannot shift non-temporal value {value!r} in column {time_col!r}")


def _apply_value_delta(row: dict[str, Any], value_columns: list[str], delta: Any) -> None:
    if not value_columns:
        raise FixtureError("params.value_columns must list at least one numeric column")
    for col in value_columns:
        if col not in row:
            raise FixtureError(f"value column {col!r} not in dataset")
        current = row[col]
        if isinstance(current, bool) or not isinstance(current, (int, float)):
            raise FixtureError(f"value column {col!r} must be numeric for correction")
        row[col] = current + delta


def _gen_chronological(fixture: Fixture, spec: HistorySpec, rng: random.Random) -> History:
    rows, _ = _sorted_rows(fixture, spec)
    chunks = _chunk_even(rows, spec.batches)
    return History([Batch([upsert_op(r) for r in chunk]) for chunk in chunks])


def _gen_late_arrival(fixture: Fixture, spec: HistorySpec, rng: random.Random) -> History:
    rows, time_col = _sorted_rows(fixture, spec)
    if len(rows) < 2:
        raise FixtureError("late_arrival requires at least 2 dataset rows")
    chunks = _chunk_even(rows, spec.batches)
    if len(chunks) < 2:
        raise FixtureError("late_arrival requires batches >= 2 with at least one arrival after the delayed row")
    first_chunk = chunks[0]
    delayed = first_chunk[0]
    # The delayed row must be strictly earlier than some row delivered first.
    later_times = [r[time_col] for chunk in chunks[1:] for r in chunk]
    if not any(delayed[time_col] < t for t in later_times):
        raise FixtureError(
            "late_arrival requires the delayed row's time_column to precede a row delivered in a later batch"
        )
    chunks[0] = first_chunk[1:]
    chunks[-1] = [*chunks[-1], delayed]
    batches = [Batch([upsert_op(r) for r in chunk]) for chunk in chunks if chunk]
    return History(batches)


def _gen_equal_timestamps(fixture: Fixture, spec: HistorySpec, rng: random.Random) -> History:
    rows, time_col = _sorted_rows(fixture, spec)
    n = min(spec.batches, len(rows))
    if n < 2:
        raise FixtureError("equal_timestamps requires batches >= 2 and at least 2 rows")
    chunks = _chunk_even(rows, n)

    def boundary_tie(cs: list[list]) -> bool:
        return any(cs[i][-1][time_col] == cs[i + 1][0][time_col] for i in range(len(cs) - 1))

    if not boundary_tie(chunks):
        # Find an adjacent duplicate-time pair in sorted order and rebuild the
        # chunks so that a chunk boundary falls between the pair.
        pair = None
        for j in range(len(rows) - 1):
            if rows[j][time_col] == rows[j + 1][time_col]:
                pair = j
                break
        if pair is None:
            raise FixtureError(
                "equal_timestamps requires at least two dataset rows with the same time_column value"
            )
        prefix = rows[: pair + 1]
        suffix = rows[pair + 1 :]
        built = None
        for kb in range(1, n):
            if len(prefix) >= kb and len(suffix) >= n - kb:
                left = _chunk_even(prefix, kb)
                right = _chunk_even(suffix, n - kb)
                built = left + right
                break
        if built is None:
            raise FixtureError("equal_timestamps could not split a timestamp tie across batches")
        chunks = built
    return History([Batch([upsert_op(r) for r in chunk]) for chunk in chunks])


def _gen_duplicate_batch(fixture: Fixture, spec: HistorySpec, rng: random.Random) -> History:
    rows, _ = _sorted_rows(fixture, spec)
    base_chunks = _chunk_even(rows, max(1, spec.batches - 1))
    replay_idx = int(spec.params.get("replay_batch", 1))
    if replay_idx < 0 or replay_idx >= len(base_chunks):
        replay_idx = len(base_chunks) - 1
    batches = [Batch([upsert_op(r) for r in chunk]) for chunk in base_chunks]
    batches.append(Batch([upsert_op(r) for r in base_chunks[replay_idx]]))
    return History(batches)


def _gen_correction(fixture: Fixture, spec: HistorySpec, rng: random.Random) -> History:
    rows, time_col = _sorted_rows(fixture, spec)
    base_chunks = _chunk_even(rows, max(1, spec.batches - 1))
    target = copy.deepcopy(_target_row(fixture, spec.params))
    value_columns = list(spec.params.get("value_columns", ["amount"]))
    delta = spec.params.get("correction_delta", 5)
    _apply_value_delta(target, value_columns, delta)
    mode = spec.params.get("correction_time", "later")
    if mode not in ("same", "later", "earlier"):
        raise FixtureError("params.correction_time must be 'same', 'later' or 'earlier'")
    days = int(spec.params.get("time_delta_days", 1))
    _shift_time(target, time_col, days if mode != "earlier" else -days, mode)
    batches = [Batch([upsert_op(r) for r in chunk]) for chunk in base_chunks]
    batches.append(Batch([upsert_op(target)]))
    return History(batches)


def _gen_key_change(fixture: Fixture, spec: HistorySpec, rng: random.Random) -> History:
    rows, time_col = _sorted_rows(fixture, spec)
    group_col = spec.params.get("group_column", "customer_id")
    _require_column(fixture.dataset, group_col, spec.generator)
    base_chunks = _chunk_even(rows, max(1, spec.batches - 1))
    target = copy.deepcopy(_target_row(fixture, spec.params))
    if "new_group_value" in spec.params:
        new_value = spec.params["new_group_value"]
    else:
        values = [r[group_col] for r in fixture.dataset.rows]
        if all(isinstance(v, int) and not isinstance(v, bool) for v in values):
            new_value = max(values) + 1
        else:
            new_value = f"{target[group_col]}_moved"
    target[group_col] = new_value
    shift_mode = spec.params.get("time_shift", "later")
    _shift_time(target, time_col, int(spec.params.get("time_delta_days", 1)), shift_mode)
    batches = [Batch([upsert_op(r) for r in chunk]) for chunk in base_chunks]
    batches.append(Batch([upsert_op(target)]))
    return History(batches)


def _gen_soft_delete(fixture: Fixture, spec: HistorySpec, rng: random.Random) -> History:
    rows, time_col = _sorted_rows(fixture, spec)
    _require_column(fixture.dataset, "is_deleted", spec.generator)
    base_chunks = _chunk_even(rows, max(1, spec.batches - 1))
    target = copy.deepcopy(_target_row(fixture, spec.params))
    target["is_deleted"] = True
    shift_mode = spec.params.get("time_shift", "later")
    _shift_time(target, time_col, int(spec.params.get("time_delta_days", 1)), shift_mode)
    batches = [Batch([upsert_op(r) for r in chunk]) for chunk in base_chunks]
    batches.append(Batch([upsert_op(target)]))
    return History(batches)


def _gen_hard_delete(fixture: Fixture, spec: HistorySpec, rng: random.Random) -> History:
    rows, _ = _sorted_rows(fixture, spec)
    base_chunks = _chunk_even(rows, max(1, spec.batches - 1))
    target = _target_row(fixture, spec.params)
    batches = [Batch([upsert_op(r) for r in chunk]) for chunk in base_chunks]
    batches.append(Batch([delete_op(fixture.dataset, target)]))
    return History(batches)


def _gen_mixed(fixture: Fixture, spec: HistorySpec, rng: random.Random) -> History:
    if spec.batches < 3:
        raise FixtureError("mixed requires batches >= 3")
    ds = fixture.dataset
    rows, time_col = _sorted_rows(fixture, spec)
    if len(rows) < 2:
        raise FixtureError("mixed requires at least 2 dataset rows")
    # Base chronology occupies batches 1..N-2 (at least two chunks).
    base_n = max(2, spec.batches - 2)
    base_n = min(base_n, len(rows))
    base_chunks = _chunk_even(rows, base_n)
    value_columns = list(spec.params.get("value_columns", []))
    group_col = spec.params.get("group_column")
    if group_col is not None:
        _require_column(ds, group_col, spec.generator)

    corr_idx = int(spec.params.get("correction_target", 0)) % len(rows)
    corr_row = copy.deepcopy(rows[corr_idx])
    if value_columns:
        delta = spec.params.get("correction_delta", 5)
        _apply_value_delta(corr_row, value_columns, delta)
    corr_mode = rng.choice(["same", "later"])
    _shift_time(corr_row, time_col, int(spec.params.get("time_delta_days", 1)), corr_mode)

    excluded = {corr_idx}
    key_row = None
    if group_col is not None and len(rows) >= 2:
        key_idx = int(spec.params.get("key_target", len(rows) - 1))
        if key_idx % len(rows) == corr_idx:
            key_idx = (corr_idx + 1) % len(rows)
        key_row = copy.deepcopy(rows[key_idx])
        values = [r[group_col] for r in rows]
        if all(isinstance(v, int) and not isinstance(v, bool) for v in values):
            key_row[group_col] = max(values) + 1
        else:
            key_row[group_col] = f"{key_row[group_col]}_moved"
        _shift_time(key_row, time_col, int(spec.params.get("time_delta_days", 1)), rng.choice(["same", "later"]))
        excluded.add(key_idx)

    candidates = [i for i in range(len(rows)) if i not in excluded]
    if not candidates:
        candidates = [i for i in range(len(rows)) if i != corr_idx]
    delay_idx = candidates[0]
    replay_idx = candidates[1] if len(candidates) > 1 else candidates[0]
    delayed_row = copy.deepcopy(rows[delay_idx])
    replay_row = copy.deepcopy(rows[replay_idx])

    batches = [Batch([upsert_op(r) for r in chunk]) for chunk in base_chunks]
    # Stress batch: a late re-delivery of an earlier row plus a duplicate replay.
    stress_ops = [upsert_op(delayed_row)]
    if replay_idx != delay_idx:
        stress_ops.append(upsert_op(replay_row))
    batches.append(Batch(stress_ops))
    # Mutation batch: correction plus optional grouping-key change.
    mutation_ops = [upsert_op(corr_row)]
    if key_row is not None:
        mutation_ops.append(upsert_op(key_row))
    batches.append(Batch(mutation_ops))
    # If base_n was clamped below spec.batches-2, the history has fewer batches
    # than requested; generators never pad with empty batches.
    return History(batches)


_GENERATOR_FUNCS: dict[str, Callable[[Fixture, HistorySpec, random.Random], History]] = {
    "chronological": _gen_chronological,
    "late_arrival": _gen_late_arrival,
    "equal_timestamps": _gen_equal_timestamps,
    "duplicate_batch": _gen_duplicate_batch,
    "correction": _gen_correction,
    "key_change": _gen_key_change,
    "soft_delete": _gen_soft_delete,
    "hard_delete": _gen_hard_delete,
    "mixed": _gen_mixed,
}


def generate_history(fixture: Fixture, spec: HistorySpec) -> History:
    """Generate a deterministic arrival history for ``fixture`` from ``spec``."""
    func = _GENERATOR_FUNCS.get(spec.generator)
    if func is None:
        raise FixtureError(
            f"unknown history generator {spec.generator!r}; expected one of {GENERATORS}"
        )
    rng = random.Random(spec.seed)
    history = func(fixture, spec, rng).normalize()
    if not history.batches:
        raise FixtureError(f"generator {spec.generator!r} produced an empty history")
    if spec.generator != "chronological" and len(history.batches) < 2:
        raise FixtureError(
            f"generator {spec.generator!r} produced fewer than 2 non-empty batches for fixture {fixture.id}"
        )
    _validate_history_against_dataset(fixture.dataset, history)
    return history


def _validate_history_against_dataset(dataset: Dataset, history: History) -> None:
    col_names = {c.name for c in dataset.columns}
    key_cols = dataset.key
    for bi, batch in enumerate(history.batches, start=1):
        if not batch.ops:
            raise FixtureError(f"batch {bi} is empty")
        for op in batch.ops:
            if op.op == "upsert":
                if op.row is None or set(op.row.keys()) != col_names:
                    raise FixtureError(f"batch {bi} upsert row does not match dataset columns")
            elif op.op == "delete":
                if op.key is None or set(op.key.keys()) != set(key_cols):
                    raise FixtureError(f"batch {bi} delete key does not match dataset.key")
            else:
                raise FixtureError(f"batch {bi} has unknown op {op.op!r}")
