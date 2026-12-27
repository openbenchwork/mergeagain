"""Command line interface for MergeAgain."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from . import __version__
from .executor import engine_versions
from .history import generate_history
from .models import (
    FixtureError,
    dump_fixture_yaml,
    jsonable,
    load_fixtures,
)
from .reports import write_reports
from .runner import run_corpus


def _format_result_line(res: dict[str, Any]) -> str:
    diverged = [h for h in res["histories"] if h["status"] == "diverged"]
    if res["kind"] == "defective":
        if diverged:
            fd = diverged[0]["first_divergence"]
            text = (
                f"OK   {res['fixture_id']}: defective detected at batch {fd['batch']} "
                f"({fd.get('signature')}): {fd.get('summary')}"
            )
            m = res.get("minimal")
            if m:
                minim = m["minimization"]
                text += (
                    f" | minimal {minim['initial_batches']}->{minim['minimal_batches']} batches, "
                    f"{minim['initial_ops']}->{minim['minimal_ops']} ops, "
                    f"{minim['oracle_unique_evaluations']} unique oracle runs"
                )
            return text
        return f"FAIL {res['fixture_id']}: defective fixture NOT detected on configured histories"
    if diverged:
        fd = diverged[0]["first_divergence"]
        return (
            f"FAIL {res['fixture_id']}: control diverged at batch {fd['batch']} "
            f"({fd.get('signature')}): {fd.get('summary')}"
        )
    return (
        f"OK   {res['fixture_id']}: control equivalent on all "
        f"{len(res['histories'])} histor{'y' if len(res['histories']) == 1 else 'ies'}"
    )


def _progress(done: int, total: int, res: dict[str, Any]) -> None:
    print(f"[{done}/{total}] {_format_result_line(res)}", file=sys.stderr, flush=True)


def cmd_validate(args: argparse.Namespace) -> int:
    try:
        fixtures = load_fixtures(args.paths)
    except FixtureError as exc:
        for err in exc.errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    errors: list[str] = []
    history_count = 0
    for fx in fixtures:
        for spec in fx.histories:
            history_count += 1
            try:
                generate_history(fx, spec)
            except FixtureError as exc:
                errors.extend(f"{fx.id}: {e}" for e in exc.errors)
        if not fx.histories and fx.explicit_history is not None:
            history_count += 1
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    defective = sum(1 for f in fixtures if f.kind == "defective")
    controls = sum(1 for f in fixtures if f.kind == "control")
    print(
        f"OK: {len(fixtures)} fixtures ({defective} defective, {controls} control), "
        f"{history_count} history definition(s) validated"
    )
    return 0


def cmd_generate(args: argparse.Namespace) -> int:
    try:
        fixtures = load_fixtures([args.fixture])
    except FixtureError as exc:
        for err in exc.errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    fx = fixtures[0]
    if fx.explicit_history is not None:
        history = fx.explicit_history
        label = "explicit minimal history"
    else:
        if args.index < 0 or args.index >= len(fx.histories):
            print(
                f"ERROR: --index {args.index} out of range (fixture has {len(fx.histories)} histories)",
                file=sys.stderr,
            )
            return 1
        spec = fx.histories[args.index]
        try:
            history = generate_history(fx, spec)
        except FixtureError as exc:
            for err in exc.errors:
                print(f"ERROR: {err}", file=sys.stderr)
            return 1
        label = spec.label()
    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(dump_fixture_yaml(fx, history=history), encoding="utf-8")
        print(f"wrote fixture with explicit history to {out}")
        return 0
    payload = {"fixture_id": fx.id, "label": label, "history": history.to_dict()}
    if args.format == "yaml":
        import yaml

        print(yaml.safe_dump(jsonable(payload), sort_keys=False))
    else:
        print(json.dumps(jsonable(payload), indent=2))
    return 0


def cmd_check(args: argparse.Namespace) -> int:
    try:
        fixtures = load_fixtures(args.paths)
    except FixtureError as exc:
        for err in exc.errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    try:
        results = run_corpus(
            fixtures,
            runtime_dir=args.runtime_dir,
            minimize=not args.no_minimize,
            use_cache=not args.no_cache,
            algorithm=args.algorithm,
            workers=args.workers,
            progress=None if args.json else _progress,
        )
    except FixtureError as exc:
        for err in exc.errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(jsonable(results), indent=2))
    else:
        for res in results:
            if args.workers > 1:
                print(_format_result_line(res))
    return 0 if all(r["expectation_met"] for r in results) else 1


def cmd_corpus(args: argparse.Namespace) -> int:
    try:
        fixtures = load_fixtures(args.paths)
    except FixtureError as exc:
        for err in exc.errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    try:
        results = run_corpus(
            fixtures,
            runtime_dir=args.runtime_dir,
            minimize=not args.no_minimize,
            use_cache=not args.no_cache,
            algorithm=args.algorithm,
            workers=args.workers,
            progress=_progress,
        )
    except FixtureError as exc:
        for err in exc.errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    engine = engine_versions()
    written = write_reports(
        results,
        args.out,
        engine=engine,
        fixtures_by_id={f.id: f for f in fixtures},
    )
    defective = [r for r in results if r["kind"] == "defective"]
    controls = [r for r in results if r["kind"] == "control"]
    detected = sum(1 for r in defective if r["detected"])
    clean = sum(1 for r in controls if not r["detected"])
    print(
        f"corpus complete: defective detected {detected}/{len(defective)}, "
        f"controls clean {clean}/{len(controls)}, reports in {args.out}"
    )
    print(
        "wrote "
        + ", ".join(
            f"{len(v)} {k}" for k, v in written.items() if v
        )
    )
    return 0 if all(r["expectation_met"] for r in results) else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mergeagain",
        description=(
            "Generate adversarial arrival histories for dbt incremental models and "
            "check whether incremental materializations match a full rebuild."
        ),
    )
    parser.add_argument("--version", action="version", version=f"mergeagain {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("validate", help="validate fixture YAML and generate all histories")
    p.add_argument("paths", nargs="+", help="fixture files or directories")
    p.set_defaults(func=cmd_validate)

    p = sub.add_parser("generate", help="generate a deterministic history for a fixture")
    p.add_argument("fixture", help="fixture YAML file")
    p.add_argument("--index", type=int, default=0, help="history spec index (default 0)")
    p.add_argument("--format", choices=["json", "yaml"], default="json")
    p.add_argument("--out", help="write fixture YAML with explicit history to this path")
    p.set_defaults(func=cmd_generate)

    p = sub.add_parser(
        "check", help="execute fixture histories with real dbt and minimize failures"
    )
    p.add_argument("paths", nargs="+", help="fixture files or directories")
    p.add_argument("--runtime-dir", default=".runtime")
    p.add_argument("--no-minimize", action="store_true")
    p.add_argument("--no-cache", action="store_true")
    p.add_argument("--algorithm", choices=["ddmin", "greedy"], default="ddmin")
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_check)

    p = sub.add_parser(
        "corpus", help="run fixtures and write JSON/CSV/JUnit/Markdown reports and exports"
    )
    p.add_argument("paths", nargs="+", help="fixture files or directories")
    p.add_argument("--out", default="reports", help="output directory (default: reports)")
    p.add_argument("--runtime-dir", default=".runtime")
    p.add_argument("--no-minimize", action="store_true")
    p.add_argument("--no-cache", action="store_true")
    p.add_argument("--algorithm", choices=["ddmin", "greedy"], default="ddmin")
    p.add_argument("--workers", type=int, default=1)
    p.set_defaults(func=cmd_corpus)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
