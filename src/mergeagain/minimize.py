"""History minimization: delta debugging (ddmin) and greedy 1-minimal reduction.

Both algorithms treat the failure oracle as a black box: ``oracle(history)``
returns True when the candidate history still diverges from the full rebuild.
Oracle answers are memoized by canonical history content.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Sequence, TypeVar

from .models import Batch, History, Op

T = TypeVar("T")


@dataclass
class MinimizationResult:
    history: History
    algorithm: str
    initial_batches: int
    initial_ops: int
    minimal_batches: int
    minimal_ops: int
    oracle_calls: int
    oracle_unique_evaluations: int

    def to_dict(self) -> dict:
        return {
            "algorithm": self.algorithm,
            "initial_batches": self.initial_batches,
            "initial_ops": self.initial_ops,
            "minimal_batches": self.minimal_batches,
            "minimal_ops": self.minimal_ops,
            "oracle_calls": self.oracle_calls,
            "oracle_unique_evaluations": self.oracle_unique_evaluations,
            "history": self.history.to_dict(),
        }


class _CachedOracle:
    def __init__(
        self,
        fn: Callable[[History], bool],
        min_batches: int = 2,
        require_incremental_failure: bool = True,
    ):
        self.fn = fn
        self.min_batches = min_batches if require_incremental_failure else 1
        self.cache: dict[str, bool] = {}
        self.calls = 0
        self.unique = 0

    def valid(self, history: History) -> bool:
        h = history.normalize()
        return len(h.batches) >= self.min_batches and h.total_ops() > 0

    def __call__(self, history: History) -> bool:
        self.calls += 1
        h = history.normalize()
        if not self.valid(h):
            return False
        key = h.canonical()
        if key in self.cache:
            return self.cache[key]
        self.unique += 1
        value = bool(self.fn(h))
        self.cache[key] = value
        return value


def _split(items: Sequence[T], n: int) -> list[list[T]]:
    n = max(1, min(n, len(items)))
    q, r = divmod(len(items), n)
    sizes = [q + (1 if i < r else 0) for i in range(n)]
    chunks: list[list[T]] = []
    pos = 0
    for size in sizes:
        chunks.append(list(items[pos : pos + size]))
        pos += size
    return chunks


def _ddmin(items: list[T], test: Callable[[list[T]], bool]) -> list[T]:
    """Classic Zeller ddmin over unique-token items."""
    items = list(items)
    n = 2
    while len(items) >= 2:
        chunks = _split(items, n)
        reduced = False
        for chunk in chunks:
            chunk_ids = {id(x) for x in chunk}
            complement = [x for x in items if id(x) not in chunk_ids]
            if complement and test(complement):
                items = complement
                n = max(n - 1, 2)
                reduced = True
                break
        if not reduced:
            for chunk in chunks:
                if test(chunk):
                    items = chunk
                    n = 2
                    reduced = True
                    break
        if not reduced:
            if n >= len(items):
                break
            n = min(2 * n, len(items))
    return items


def _greedy(items: list[T], test: Callable[[list[T]], bool]) -> list[T]:
    items = list(items)
    changed = True
    while changed:
        changed = False
        i = 0
        while i < len(items):
            candidate = items[:i] + items[i + 1 :]
            if candidate and test(candidate):
                items = candidate
                changed = True
            else:
                i += 1
    return items


def _build_from_batch_tokens(initial: Batch, tokens: list[tuple[int, Batch]]) -> History:
    batches = [initial] + [batch for _, batch in sorted(tokens, key=lambda t: t[0])]
    return History([Batch(list(b.ops)) for b in batches]).normalize()


def _build_from_op_tokens(tokens: list[tuple[int, int, Op]]) -> History:
    grouped: dict[int, list[Op]] = {}
    for batch_idx, _op_idx, op in sorted(tokens, key=lambda t: (t[0], t[1])):
        grouped.setdefault(batch_idx, []).append(op)
    return History([Batch(grouped[k]) for k in sorted(grouped)]).normalize()


def minimize_history(
    history: History,
    oracle: Callable[[History], bool],
    *,
    algorithm: str = "ddmin",
    require_incremental_failure: bool = True,
) -> MinimizationResult:
    """Reduce ``history`` to a minimal history that still satisfies ``oracle``.

    ``oracle`` must return True for ``history``; ValueError is raised otherwise.
    Minimized histories keep at least two non-empty batches when
    ``require_incremental_failure`` is true, so the reproduction still exercises
    an incremental run after the initial load.
    """
    if algorithm not in ("ddmin", "greedy"):
        raise ValueError("algorithm must be 'ddmin' or 'greedy'")
    history = history.normalize()
    cached = _CachedOracle(oracle, require_incremental_failure=require_incremental_failure)
    if not cached(history):
        raise ValueError("cannot minimize: oracle(history) is not failing")
    initial_batches = len(history.batches)
    initial_ops = history.total_ops()
    minimise = _ddmin if algorithm == "ddmin" else _greedy

    # Phase 1: batches.  The initial-load batch is fixed; arrival batches are
    # candidate tokens.
    initial_batch = history.batches[0]
    arrival_tokens = list(enumerate(history.batches[1:], start=1))

    def test_batch_subset(subset: list[tuple[int, Batch]]) -> bool:
        candidate = _build_from_batch_tokens(initial_batch, subset)
        return cached(candidate)

    kept_arrivals = minimise(arrival_tokens, test_batch_subset)
    kept_batch_indices = {0} | {idx for idx, _ in kept_arrivals}
    phase1_batches = [history.batches[i] for i in sorted(kept_batch_indices)]

    # Phase 2: individual operations across all kept batches.  Dropping all
    # operations of a batch removes that batch; empty batches are normalized out.
    op_tokens: list[tuple[int, int, Op]] = []
    for bi, batch in enumerate(phase1_batches):
        for oi, op in enumerate(batch.ops):
            op_tokens.append((bi, oi, op))

    def test_op_subset(subset: list[tuple[int, int, Op]]) -> bool:
        candidate = _build_from_op_tokens(subset)
        return cached(candidate)

    # Phase-1 history is failing by construction, so the full op token list is
    # a valid starting point for operation-level reduction (including when a
    # single batch holds all remaining operations).
    kept_ops = minimise(op_tokens, test_op_subset)
    # Record the original-batch-index layout in a normalised minimal history.
    # Batch numbering is renumbered 1..k by normalize()/reporting.
    minimal = _build_from_op_tokens(kept_ops)
    if not cached(minimal):  # pragma: no cover - defensive
        raise RuntimeError("minimization produced a non-failing history")
    return MinimizationResult(
        history=minimal,
        algorithm=algorithm,
        initial_batches=initial_batches,
        initial_ops=initial_ops,
        minimal_batches=len(minimal.batches),
        minimal_ops=minimal.total_ops(),
        oracle_calls=cached.calls,
        oracle_unique_evaluations=cached.unique,
    )
