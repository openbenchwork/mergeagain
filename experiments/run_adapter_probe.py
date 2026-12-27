#!/usr/bin/env python3
"""Regenerate reports/adapter_behavior.json from real dbt-duckdb executions."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from mergeagain.probe import run_adapter_probe


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-dir", default=".runtime")
    parser.add_argument("--out", default="reports/adapter_behavior.json")
    args = parser.parse_args()
    report = run_adapter_probe(args.runtime_dir)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {out} ({len(report['cases'])} probe cases)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
