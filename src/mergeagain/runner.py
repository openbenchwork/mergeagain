"""Corpus orchestration: run fixture histories, classify, minimize, summarize."""

from __future__ import annotations

import multiprocessing
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Callable

from .executor import ExecutionResult, run_history
from .history import generate_history
from .minimize import minimize_history
from .models import Fixture, History, HistorySpec

ProgressFn = Callable[[int, int, dict[str, Any]], None]


def _history_record(
    label: str,
    spec: HistorySpec | None,
    history: History,
    result: ExecutionResult,
) -> dict[str, Any]:
    return {
        "label": label,
        "spec": spec.to_dict() if spec is not None else None,
        "history": history.to_dict(),
        "status": result.status,
        "executed_batches": result.executed_batches,
        "total_batches": result.total_batches,
        "first_divergence": result.first_divergence,
        "history_digest": result.history_digest,
    }


def minimize_failing_history(
    fixture: Fixture,
    failing_history: History,
    *,
    runtime_dir: str | Path,
    use_cache: bool = True,
    algorithm: str = "ddmin",
) -> dict[str, Any]:
    oracle_results: dict[str, ExecutionResult] = {}

    def oracle(candidate: History) -> bool:
        normalised = candidate.normalize()
        res = run_history(fixture, normalised, runtime_dir=runtime_dir, use_cache=use_cache)
        oracle_results[normalised.canonical()] = res
        return res.diverged

    minim = minimize_history(failing_history, oracle, algorithm=algorithm)
    final_key = minim.history.canonical()
    final_result = oracle_results.get(final_key)
    if final_result is None:
        final_result = run_history(
            fixture, minim.history, runtime_dir=runtime_dir, use_cache=use_cache
        )
    return {
        "history": minim.history.to_dict(),
        "first_divergence": final_result.first_divergence,
        "executed_batches": final_result.executed_batches,
        "total_batches": len(minim.history.batches),
        "minimization": {
            "algorithm": minim.algorithm,
            "initial_batches": minim.initial_batches,
            "initial_ops": minim.initial_ops,
            "minimal_batches": minim.minimal_batches,
            "minimal_ops": minim.minimal_ops,
            "oracle_calls": minim.oracle_calls,
            "oracle_unique_evaluations": minim.oracle_unique_evaluations,
        },
    }


def run_fixture(
    fixture: Fixture,
    *,
    runtime_dir: str | Path = ".runtime",
    minimize: bool = True,
    use_cache: bool = True,
    algorithm: str = "ddmin",
) -> dict[str, Any]:
    """Run every configured history for one fixture and minimize its first failure."""
    jobs: list[tuple[str, HistorySpec | None, History]] = []
    if fixture.explicit_history is not None:
        jobs.append(("explicit minimal history", None, fixture.explicit_history))
    else:
        for spec in fixture.histories:
            jobs.append((spec.label(), spec, generate_history(fixture, spec)))

    records: list[dict[str, Any]] = []
    first_failure: tuple[str, HistorySpec | None, History, ExecutionResult] | None = None
    for label, spec, history in jobs:
        result = run_history(
            fixture, history, runtime_dir=runtime_dir, use_cache=use_cache
        )
        records.append(_history_record(label, spec, history, result))
        if result.diverged:
            first_failure = (label, spec, history, result)
            break

    detected = first_failure is not None
    minimal: dict[str, Any] | None = None
    if detected and minimize:
        assert first_failure is not None
        label, spec, history, first_result = first_failure
        minimal = minimize_failing_history(
            fixture,
            history,
            runtime_dir=runtime_dir,
            use_cache=use_cache,
            algorithm=algorithm,
        )
        minimal["original_label"] = label
        minimal["original_spec"] = spec.to_dict() if spec is not None else None
        minimal["original_history_digest"] = first_result.history_digest
        minimal["original_batches"] = len(history.batches)
        minimal["original_ops"] = history.total_ops()

    if fixture.kind == "defective":
        expectation_met = detected
    else:
        expectation_met = not detected

    return {
        "fixture_id": fixture.id,
        "title": fixture.title,
        "kind": fixture.kind,
        "failure_pattern": fixture.failure_pattern,
        "strategy": fixture.strategy,
        "unique_key": list(fixture.unique_key) if fixture.unique_key else None,
        "history_retaining": fixture.history_retaining,
        "equivalence": fixture.equivalence.to_dict(),
        "notes": fixture.notes,
        "histories": records,
        "detected": detected,
        "expectation_met": expectation_met,
        "minimal": minimal,
    }


def _worker(payload: tuple[Fixture, str, bool, bool, str]) -> dict[str, Any]:
    fixture, runtime_dir, minimize, use_cache, algorithm = payload
    return run_fixture(
        fixture,
        runtime_dir=runtime_dir,
        minimize=minimize,
        use_cache=use_cache,
        algorithm=algorithm,
    )


def run_corpus(
    fixtures: list[Fixture],
    *,
    runtime_dir: str | Path = ".runtime",
    minimize: bool = True,
    use_cache: bool = True,
    algorithm: str = "ddmin",
    workers: int = 1,
    progress: ProgressFn | None = None,
) -> list[dict[str, Any]]:
    """Run fixtures sequentially or in worker processes, preserving input order."""
    total = len(fixtures)
    results: list[dict[str, Any] | None] = [None] * total
    if workers <= 1:
        for i, fixture in enumerate(fixtures, start=1):
            res = run_fixture(
                fixture,
                runtime_dir=runtime_dir,
                minimize=minimize,
                use_cache=use_cache,
                algorithm=algorithm,
            )
            results[i - 1] = res
            if progress:
                progress(i, total, res)
        return [r for r in results if r is not None]

    payloads = [
        (f, str(runtime_dir), minimize, use_cache, algorithm) for f in fixtures
    ]
    ctx = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as pool:
        future_to_index = {
            pool.submit(_worker, payload): idx for idx, payload in enumerate(payloads)
        }
        done = 0
        for future in as_completed(future_to_index):
            idx = future_to_index[future]
            res = future.result()
            results[idx] = res
            done += 1
            if progress:
                progress(done, total, res)
    return [r for r in results if r is not None]
