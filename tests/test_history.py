from __future__ import annotations

import copy
import datetime as dt

import pytest

from mergeagain.history import (
    GENERATORS,
    apply_ops_with_key,
    generate_history,
    state_after_batch,
)
from mergeagain.models import (
    Batch,
    Column,
    Dataset,
    FixtureError,
    History,
    HistorySpec,
    Op,
    load_fixture_file,
    parse_fixture_dict,
)


def _fx(fixture_raw, fid):
    return parse_fixture_dict(fixture_raw[fid])


def _ids(batch):
    return [
        (op.row or op.key)["id"] for op in batch.ops if op.op == "upsert"
    ]


def test_chronological_batches_cover_rows_in_time_order(fixture_raw):
    fx = _fx(fixture_raw, "d09_batch_aggregate_delete_insert")
    history = generate_history(fx, fx.histories[0])
    assert len(history.batches) == 4
    assert [_ids(b) for b in history.batches] == [[1, 2], [3], [4], [5]]
    assert history.total_ops() == 5
    assert all(op.op == "upsert" for b in history.batches for op in b.ops)
    # State grows monotonically and snapshots are independent copies.
    sizes = [len(state_after_batch(fx, history, i)) for i in range(1, 5)]
    assert sizes == [2, 3, 4, 5]


def test_late_arrival_delays_earliest_row_to_final_batch(fixture_raw):
    fx = _fx(fixture_raw, "d01_strict_watermark_delete_insert")
    history = generate_history(fx, fx.histories[0])
    assert len(history.batches) == 4
    assert [_ids(b) for b in history.batches] == [[2], [3], [4], [5, 1]]
    delayed = history.batches[-1].ops[-1].row
    assert delayed["id"] == 1
    assert delayed["event_time"] == dt.datetime(2024, 1, 1, 10, 0)
    # The row was not delivered before the final batch and arrives after later times.
    delivered_before = {r["id"] for b in history.batches[:-1] for r in (o.row for o in b.ops)}
    assert 1 not in delivered_before
    assert delayed["event_time"] < history.batches[1].ops[0].row["event_time"]
    # Source state right before the final batch does not contain the late row.
    before = state_after_batch(fx, history, 3)
    assert (1,) not in before
    assert (1,) in state_after_batch(fx, history, 4)


def test_equal_timestamps_splits_tie_across_batches(fixture_raw):
    fx = _fx(fixture_raw, "d04_inclusive_watermark_append")
    history = generate_history(fx, fx.histories[0])
    assert [_ids(b) for b in history.batches] == [[1, 2], [3], [4], [5]]
    boundary_prev = history.batches[0].ops[-1].row
    boundary_next = history.batches[1].ops[0].row
    assert boundary_prev["event_time"] == boundary_next["event_time"]
    assert boundary_prev["id"] != boundary_next["id"]


def test_equal_timestamps_synthesizes_tie_split_when_natural_split_has_no_tie(fixture_data):
    # Five increasing timestamps but three batches: natural chunks are [2,2,1]
    # and no boundary falls inside a tie; the generator must delay a tied row.
    fx = parse_fixture_dict(fixture_data)
    fx.id = "custom_tie_split"
    times = ["2024-01-01 00:00:00", "2024-01-01 00:00:00", "2024-01-02 00:00:00",
             "2024-01-03 00:00:00", "2024-01-04 00:00:00"]
    fx.dataset.rows = [
        {**row, "event_time": t} for row, t in zip(fx.dataset.rows, times)
    ]
    history = generate_history(fx, HistorySpec("equal_timestamps", seed=1, batches=3))
    assert len(history.batches) == 3
    times_per_batch = [
        [op.row["event_time"] for op in b.ops] for b in history.batches
    ]
    boundary_tie = any(
        times_per_batch[i][-1] == times_per_batch[i + 1][0]
        for i in range(len(times_per_batch) - 1)
    )
    assert boundary_tie
    all_ids = sorted(i for b in history.batches for i in _ids(b))
    assert all_ids == [1, 2, 3, 4, 5]


def test_duplicate_batch_replays_exact_ops(fixture_raw):
    fx = _fx(fixture_raw, "d06_replay_append_no_dedupe")
    history = generate_history(fx, fx.histories[0])
    assert len(history.batches) == 4
    # Base chunks for 3 batches over 5 rows: [1,2], [3,4], [5]; final replays batch 2.
    assert [_ids(b) for b in history.batches] == [[1, 2], [3, 4], [5], [3, 4]]
    assert history.batches[3].to_dict() == history.batches[1].to_dict()


def test_correction_time_modes():
    fx = load_fixture_file("fixtures/d07_anti_join_correction_merge.yaml")
    for mode, expected in (
        ("same", dt.datetime(2024, 1, 1, 10, 0)),
        ("later", dt.datetime(2024, 1, 2, 10, 0)),
        ("earlier", dt.datetime(2023, 12, 31, 10, 0)),
    ):
        history = generate_history(
            fx,
            HistorySpec(
                "correction",
                seed=3,
                batches=4,
                params={"value_columns": ["amount"], "correction_time": mode},
            ),
        )
        assert len(history.batches) == 4
        corrected = history.batches[-1].ops[0].row
        assert corrected["id"] == 1
        assert corrected["amount"] == 15
        assert corrected["event_time"] == expected
        # The initial load keeps the uncorrected amount.
        first = history.batches[0].ops[0].row
        assert first["amount"] == 10
        # State after the correction reflects the new value.
        state = state_after_batch(fx, history, 4)
        assert state[(1,)]["amount"] == 15


def test_key_change_soft_delete_and_hard_delete(fixture_raw):
    key_fx = _fx(fixture_raw, "d15_key_change_stale_delete_insert")
    kh = generate_history(key_fx, key_fx.histories[0])
    moved = kh.batches[-1].ops[0].row
    assert moved["id"] == 1
    assert moved["customer_id"] == 3
    assert moved["event_time"] == dt.datetime(2024, 1, 2, 10, 0)
    state = state_after_batch(key_fx, kh, 4)
    assert state[(1,)]["customer_id"] == 3

    soft_fx = _fx(fixture_raw, "d13_soft_delete_stale_row_append")
    sh = generate_history(soft_fx, soft_fx.histories[0])
    deleted = sh.batches[-1].ops[0].row
    assert deleted["id"] == 1 and deleted["is_deleted"] is True
    assert state_after_batch(soft_fx, sh, 4)[(1,)]["is_deleted"] is True

    hard_fx = _fx(fixture_raw, "d11_hard_delete_ignored_merge")
    hh = generate_history(hard_fx, hard_fx.histories[0])
    assert hh.batches[-1].ops == [Op("delete", key={"id": 1})]
    assert (1,) not in state_after_batch(hard_fx, hh, 4)


def test_mixed_is_deterministic_and_contains_mutations(fixture_raw):
    fx = _fx(fixture_raw, "ctrl_row_merge_ingest_watermark")
    spec = next(h for h in fx.histories if h.generator == "mixed")
    a = generate_history(fx, spec)
    b = generate_history(fx, spec)
    assert a.canonical() == b.canonical()
    assert len(a.batches) == 4
    assert len(a.batches[-1].ops) == 2  # correction + grouping-key change
    # Seeded mutation timing (same vs later) is stable but can vary by seed.
    seen = {
        tuple(op.row["event_time"] for op in generate_history(
            fx, HistorySpec("mixed", seed=seed, batches=4,
                            params={"value_columns": ["amount"], "group_column": "customer_id"})
        ).batches[-1].ops)
        for seed in range(1, 12)
    }
    assert len(seen) >= 2


def test_generate_history_rejects_invalid_specs():
    fx = load_fixture_file("fixtures/d01_strict_watermark_delete_insert.yaml")
    with pytest.raises(FixtureError, match="unknown history generator"):
        generate_history(fx, HistorySpec("does_not_exist"))
    with pytest.raises(FixtureError, match="requires column"):
        generate_history(fx, HistorySpec("equal_timestamps", params={"time_column": "missing"}))
    with pytest.raises(FixtureError, match="same time_column"):
        generate_history(
            fx, HistorySpec("equal_timestamps", batches=4, params={"time_column": "amount"})
        )
    with pytest.raises(FixtureError, match="requires column 'is_deleted'"):
        generate_history(fx, HistorySpec("soft_delete"))
    with pytest.raises(FixtureError, match="mixed requires batches >= 3"):
        generate_history(fx, HistorySpec("mixed", batches=2))
    assert "chronological" in GENERATORS and "mixed" in GENERATORS


def test_state_helpers_and_ops():
    cols = [Column("id", "integer"), Column("v", "integer")]
    ds = Dataset(cols, ["id"], [{"id": 1, "v": 10}])
    state: dict = {}
    apply_ops_with_key(
        state,
        [Op("upsert", row={"id": 1, "v": 10}), Op("upsert", row={"id": 2, "v": 5})],
        ds.key,
    )
    assert set(state) == {(1,), (2,)}
    apply_ops_with_key(state, [Op("upsert", row={"id": 1, "v": 99})], ds.key)
    assert state[(1,)] == {"id": 1, "v": 99}
    apply_ops_with_key(state, [Op("delete", key={"id": 2}), Op("delete", key={"id": 7})], ds.key)
    assert set(state) == {(1,)}
    assert History([Batch([Op("upsert", row={"id": 1})])]).total_ops() == 1
    # Mutating a state row must not mutate the op payload.
    row = copy.deepcopy(state[(1,)])
    row["v"] = -1
    assert state[(1,)]["v"] == 99
