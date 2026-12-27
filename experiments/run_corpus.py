#!/usr/bin/env python3
"""Regenerate the checked-in corpus reports deterministically.

Uses the same CLI entry point as users.  Results are cached under .runtime/ so
restarting after an interruption only re-executes unfinished scenarios; pass
--no-cache for a clean from-scratch run.
"""

from __future__ import annotations

import argparse
import sys

from mergeagain.cli import main as cli_main


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixtures", default="fixtures", help="fixture directory or files")
    parser.add_argument("--out", default="reports", help="report output directory")
    parser.add_argument("--runtime-dir", default=".runtime")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--algorithm", choices=["ddmin", "greedy"], default="ddmin")
    parser.add_argument("--no-cache", action="store_true")
    parser.add_argument("--no-minimize", action="store_true")
    args = parser.parse_args()
    argv = [
        "corpus",
        args.fixtures,
        "--out",
        args.out,
        "--runtime-dir",
        args.runtime_dir,
        "--workers",
        str(args.workers),
        "--algorithm",
        args.algorithm,
    ]
    if args.no_cache:
        argv.append("--no-cache")
    if args.no_minimize:
        argv.append("--no-minimize")
    return cli_main(argv)


if __name__ == "__main__":
    sys.exit(main())
