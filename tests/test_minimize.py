from __future__ import annotations

import pytest

from mergeagain.minimize import minimize_history
from mergeagain.models import Batch, History, Op


def _h(*tags_per_batch):
    return History(
        [
            Batch([Op("upsert", row={"id": i, "tag": tag}) for tag in tags])
            for i, tags in enumerate(tags_per_batch, start=1)
        ]
    )


def _contains_bad(history: History) -> bool:
    return any(
        op.row and op.row.get("tag") == "bad"
        for batch in history.batches[1:]
        for op in batch.ops
    )


def _is_1_minimal(history: History, oracle) -> bool:
    for bi, batch in enumerate(history.batches):
        for oi in range(len(batch.ops)):
            candidate = [
                Batch([op for j, op in enumerate(b.ops) if not (b_i == bi and j == oi)])
                for b_i, b in enumerate(history.batches)
            ]
            candidate = [b for b in candidate if b.ops]
            if len(candidate) >= 2 and oracle(History(candidate)):
                return False
    # Removing an entire arrival batch must also break the failure.
    for bi in range(1, len(history.batches)):
        candidate = [b for j, b in enumerate(history.batches) if j != bi]
        if len(candidate) >= 2 and oracle(History(candidate)):
            return False
    return True


def test_ddmin_reduces_to_one_minimal_counterexample():
    history = _h(["init", "init"], ["noise", "noise"], ["bad", "noise"])
    result = minimize_history(history, _contains_bad, algorithm="ddmin")
    assert result.minimal_batches == 2
    assert result.minimal_ops == 2
    assert result.initial_batches == 3 and result.initial_ops == 6
    assert result.oracle_calls > result.oracle_unique_evaluations >= 2
    assert _contains_bad(result.history)
    assert _is_1_minimal(result.history, _contains_bad)
    assert len(result.history.batches) == 2
    assert result.history.batches[1].ops[0].row["tag"] == "bad"


def test_greedy_minimize_matches_ddmin_semantics():
    history = _h(["init", "init"], ["noise", "noise"], ["bad", "noise"])
    result = minimize_history(history, _contains_bad, algorithm="greedy")
    assert result.algorithm == "greedy"
    assert result.minimal_batches == 2 and result.minimal_ops == 2
    assert _contains_bad(result.history)
    assert _is_1_minimal(result.history, _contains_bad)


def test_minimize_preserves_two_batch_incremental_requirement():
    history = _h(["a", "b"], ["c", "d"], ["e", "f"])
    result = minimize_history(history, lambda h: True, algorithm="ddmin")
    assert result.minimal_batches == 2
    assert result.minimal_ops == 2
    assert [len(b.ops) for b in result.history.batches] == [1, 1]

    # Without the incremental-failure requirement a single batch with one op
    # is a valid (if trivial) counterexample.
    relaxed = minimize_history(
        history, lambda h: True, algorithm="ddmin", require_incremental_failure=False
    )
    assert relaxed.minimal_batches == 1 and relaxed.minimal_ops == 1


def test_minimize_noop_when_only_full_history_fails():
    history = _h(["a", "b"], ["c", "d"])
    exact = history.canonical()
    calls = []

    def oracle(h: History) -> bool:
        calls.append(h.canonical())
        return h.canonical() == exact

    result = minimize_history(history, oracle, algorithm="greedy")
    assert result.minimal_batches == 2 and result.minimal_ops == 4
    assert result.history.canonical() == exact
    assert result.oracle_unique_evaluations == len(calls) > 1
    assert result.oracle_calls >= len(calls)


def test_minimize_rejects_non_failing_and_unknown_algorithm():
    history = _h(["a"], ["b"])
    with pytest.raises(ValueError, match="oracle\\(history\\) is not failing"):
        minimize_history(history, lambda h: False)
    with pytest.raises(ValueError, match="algorithm must be"):
        minimize_history(history, lambda h: True, algorithm="magic")


def test_minimize_drops_empty_batches_when_ops_removed():
    # Only one op in the middle batch is bad; removing all other ops must drop
    # the resulting empty batches and renumber.
    history = _h(["x"], ["bad", "y"], ["z"])
    result = minimize_history(history, _contains_bad, algorithm="ddmin")
    assert result.minimal_batches == 2
    assert result.minimal_ops == 2
    assert result.history.batches[1].ops[0].row["tag"] == "bad"
    assert all(b.ops for b in result.history.batches)
