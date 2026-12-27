"""Deterministic report and fixture exports for MergeAgain corpus runs."""

from __future__ import annotations

import csv
import io
import json
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

from .compare import ComparisonResult
from .models import (
    EquivalenceContract,
    Fixture,
    canonical_json,
    dump_fixture_yaml,
    jsonable,
)

REPORT_SCHEMA_VERSION = 1


def summarize(results: list[dict[str, Any]]) -> dict[str, Any]:
    results = sorted(results, key=lambda r: r["fixture_id"])
    defective = [r for r in results if r["kind"] == "defective"]
    controls = [r for r in results if r["kind"] == "control"]
    patterns: dict[str, dict[str, int]] = {}
    strategies: dict[str, dict[str, int]] = {}
    signatures: dict[str, int] = {}
    for r in results:
        st = strategies.setdefault(
            r["strategy"],
            {
                "fixtures": 0,
                "defective": 0,
                "defective_detected": 0,
                "control": 0,
                "controls_clean": 0,
                "expectation_met": 0,
            },
        )
        st["fixtures"] += 1
        st[r["kind"]] += 1
        st["expectation_met"] += int(bool(r["expectation_met"]))
        if r["kind"] == "defective":
            st["defective_detected"] += int(bool(r["detected"]))
        elif not r["detected"]:
            st["controls_clean"] += 1
    for r in defective:
        pat = patterns.setdefault(r["failure_pattern"], {"total": 0, "detected": 0})
        pat["total"] += 1
        pat["detected"] += int(bool(r["detected"]))
        if r.get("minimal"):
            sig = r["minimal"]["first_divergence"].get("signature") or "unknown"
            signatures[sig] = signatures.get(sig, 0) + 1
    minimized = [r for r in defective if r.get("minimal")]
    histories_run = sum(len(r["histories"]) for r in results)
    return {
        "fixtures_total": len(results),
        "fixtures_expectation_met": sum(1 for r in results if r["expectation_met"]),
        "defective_total": len(defective),
        "defective_detected": sum(1 for r in defective if r["detected"]),
        "controls_total": len(controls),
        "controls_clean": sum(1 for r in controls if not r["detected"]),
        "histories_run": histories_run,
        "minimized_fixtures": len(minimized),
        "original_batches_total": sum(r["minimal"]["minimization"]["initial_batches"] for r in minimized),
        "minimal_batches_total": sum(r["minimal"]["minimization"]["minimal_batches"] for r in minimized),
        "original_ops_total": sum(r["minimal"]["minimization"]["initial_ops"] for r in minimized),
        "minimal_ops_total": sum(r["minimal"]["minimization"]["minimal_ops"] for r in minimized),
        "oracle_unique_evaluations_total": sum(
            r["minimal"]["minimization"]["oracle_unique_evaluations"] for r in minimized
        ),
        "divergence_signatures": dict(sorted(signatures.items())),
        "failure_patterns": dict(sorted(patterns.items())),
        "strategies": dict(sorted(strategies.items())),
    }


def corpus_json(results: list[dict[str, Any]], engine: dict[str, Any]) -> str:
    results = sorted(results, key=lambda r: r["fixture_id"])
    payload = {
        "schema_version": REPORT_SCHEMA_VERSION,
        "engine": engine,
        "summary": summarize(results),
        "fixtures": results,
    }
    return json.dumps(jsonable(payload), sort_keys=True, indent=2, ensure_ascii=True) + "\n"


def results_csv(results: list[dict[str, Any]]) -> str:
    results = sorted(results, key=lambda r: r["fixture_id"])
    fields = [
        "fixture_id",
        "kind",
        "strategy",
        "unique_key",
        "failure_pattern",
        "history_retaining",
        "histories_run",
        "histories_diverged",
        "detected",
        "expectation_met",
        "first_divergence_batch",
        "first_divergence_signature",
        "original_batches",
        "original_ops",
        "minimal_batches",
        "minimal_ops",
        "oracle_calls",
        "oracle_unique_evaluations",
        "minimization_algorithm",
    ]
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    for r in results:
        diverged = [h for h in r["histories"] if h["status"] == "diverged"]
        first_div = diverged[0]["first_divergence"] if diverged else None
        minimal = r.get("minimal")
        minim = minimal["minimization"] if minimal else None
        writer.writerow(
            {
                "fixture_id": r["fixture_id"],
                "kind": r["kind"],
                "strategy": r["strategy"],
                "unique_key": "|".join(r["unique_key"] or []),
                "failure_pattern": r["failure_pattern"],
                "history_retaining": r["history_retaining"],
                "histories_run": len(r["histories"]),
                "histories_diverged": len(diverged),
                "detected": r["detected"],
                "expectation_met": r["expectation_met"],
                "first_divergence_batch": first_div.get("batch") if first_div else "",
                "first_divergence_signature": first_div.get("signature") if first_div else "",
                "original_batches": minim["initial_batches"] if minim else "",
                "original_ops": minim["initial_ops"] if minim else "",
                "minimal_batches": minim["minimal_batches"] if minim else "",
                "minimal_ops": minim["minimal_ops"] if minim else "",
                "oracle_calls": minim["oracle_calls"] if minim else "",
                "oracle_unique_evaluations": minim["oracle_unique_evaluations"] if minim else "",
                "minimization_algorithm": minim["algorithm"] if minim else "",
            }
        )
    return buf.getvalue()


def junit_xml(results: list[dict[str, Any]]) -> str:
    results = sorted(results, key=lambda r: r["fixture_id"])
    failures = sum(1 for r in results if not r["expectation_met"])
    suite = ET.Element(
        "testsuite",
        {
            "name": "mergeagain.corpus",
            "tests": str(len(results)),
            "failures": str(failures),
            "errors": "0",
            "skipped": "0",
        },
    )
    for r in results:
        case = ET.SubElement(
            suite,
            "testcase",
            {"classname": f"mergeagain.{r['kind']}", "name": r["fixture_id"]},
        )
        if not r["expectation_met"]:
            diverged = [h for h in r["histories"] if h["status"] == "diverged"]
            if r["kind"] == "defective":
                message = "defective fixture was not detected by any configured history"
            else:
                message = (
                    "control fixture diverged: "
                    + (diverged[0]["first_divergence"].get("summary", "") if diverged else "unknown")
                )
            failure = ET.SubElement(case, "failure", {"message": message})
            failure.text = canonical_json(
                {
                    "fixture_id": r["fixture_id"],
                    "kind": r["kind"],
                    "failure_pattern": r["failure_pattern"],
                    "histories": [
                        {
                            "label": h["label"],
                            "status": h["status"],
                            "first_divergence": h.get("first_divergence"),
                        }
                        for h in r["histories"]
                    ],
                }
            )
        out_lines = [
            f"title: {r['title']}",
            f"strategy: {r['strategy']} unique_key={r['unique_key']}",
            f"failure_pattern: {r['failure_pattern']}",
            f"histories_run: {len(r['histories'])} detected={r['detected']}",
        ]
        for h in r["histories"]:
            fd = h.get("first_divergence")
            line = f"history: {h['label']} -> {h['status']}"
            if fd:
                line += f" at batch {fd['batch']} ({fd.get('signature')}): {fd.get('summary')}"
            out_lines.append(line)
        if r.get("minimal"):
            m = r["minimal"]
            minim = m["minimization"]
            out_lines.append(
                "minimal: "
                f"batches {minim['initial_batches']}->{minim['minimal_batches']}, "
                f"ops {minim['initial_ops']}->{minim['minimal_ops']}, "
                f"oracle_calls={minim['oracle_calls']}, "
                f"unique_evaluations={minim['oracle_unique_evaluations']}"
            )
        system_out = ET.SubElement(case, "system-out")
        system_out.text = "\n".join(out_lines)
    ET.indent(suite, space="  ")
    return '<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(suite, encoding="unicode") + "\n"


def summary_markdown(results: list[dict[str, Any]], engine: dict[str, Any]) -> str:
    results = sorted(results, key=lambda r: r["fixture_id"])
    s = summarize(results)
    lines = [
        "# MergeAgain corpus report",
        "",
        "Generated deterministically by `mergeagain corpus` (no timestamps or wall-clock fields).",
        "",
        "Pinned engine: "
        + ", ".join(f"`{k}={v}`" for k, v in sorted(engine.items()))
        + ".",
        "",
        "## Totals",
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| Fixtures | {s['fixtures_total']} |",
        f"| Expectation met | {s['fixtures_expectation_met']} / {s['fixtures_total']} |",
        f"| Defective detected | {s['defective_detected']} / {s['defective_total']} |",
        f"| Equivalent controls clean | {s['controls_clean']} / {s['controls_total']} |",
        f"| Histories executed | {s['histories_run']} |",
        f"| Failing fixtures minimized | {s['minimized_fixtures']} |",
        f"| Minimal reduction (batches) | {s['original_batches_total']} -> {s['minimal_batches_total']} |",
        f"| Minimal reduction (ops) | {s['original_ops_total']} -> {s['minimal_ops_total']} |",
        f"| Unique minimized-history evaluations | {s['oracle_unique_evaluations_total']} |",
        "",
        "## Defective fixtures",
        "",
        "| Fixture | Failure pattern | Strategy | Generator | Diverges at batch | Kind | Batches B->M | Ops B->M | Oracle calls (unique) |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        if r["kind"] != "defective":
            continue
        diverged = [h for h in r["histories"] if h["status"] == "diverged"]
        fd = diverged[0]["first_divergence"] if diverged else None
        gen = diverged[0]["label"].split(",")[0] if diverged else (r["histories"][0]["label"].split(",")[0] if r["histories"] else "")
        m = r.get("minimal")
        if m:
            minim = m["minimization"]
            bim = f"{minim['initial_batches']}->{minim['minimal_batches']}"
            oim = f"{minim['initial_ops']}->{minim['minimal_ops']}"
            calls = f"{minim['oracle_calls']} ({minim['oracle_unique_evaluations']})"
        else:
            bim = oim = calls = "-"
        lines.append(
            "| `{id}` | {pat} | {strat} | {gen} | {batch} | {kind} | {bim} | {oim} | {calls} |".format(
                id=r["fixture_id"],
                pat=r["failure_pattern"],
                strat=r["strategy"],
                gen=gen,
                batch=fd["batch"] if fd else "NOT DETECTED",
                kind=fd.get("signature") if fd else "-",
                bim=bim,
                oim=oim,
                calls=calls,
            )
        )
    lines.extend(
        [
            "",
            "## Control fixtures",
            "",
            "| Fixture | Strategy | Unique key | Contract | Histories run | Status |",
            "|---|---|---|---|---|---|",
        ]
    )
    for r in results:
        if r["kind"] != "control":
            continue
        diverged = [h for h in r["histories"] if h["status"] == "diverged"]
        if diverged:
            status = f"DIVERGED at batch {diverged[0]['first_divergence']['batch']}"
        else:
            status = "equivalent on all histories"
        contract = r["equivalence"]["mode"]
        if r["equivalence"].get("ignore_columns"):
            contract += " (ignores " + ", ".join(r["equivalence"]["ignore_columns"]) + ")"
        if r["history_retaining"]:
            contract += "; declared history"
        lines.append(
            f"| `{r['fixture_id']}` | {r['strategy']} | {', '.join(r['unique_key'] or ['-'])} | "
            f"{contract} | {len(r['histories'])} | {status} |"
        )
    lines.extend(["", "## Failure patterns (defective fixtures)", "", "| Pattern | Detected | Total |", "|---|---|---|"])
    for pat, counts in s["failure_patterns"].items():
        lines.append(f"| {pat} | {counts['detected']} | {counts['total']} |")
    lines.extend(["", "## Strategies", "", "| Strategy | Fixtures | Defective detected | Controls clean |", "|---|---|---|---|"])
    for strat, counts in s["strategies"].items():
        lines.append(
            f"| {strat} | {counts['fixtures']} | {counts['defective_detected']} / {counts['defective']} | "
            f"{counts['controls_clean']} / {counts['control']} |"
        )
    lines.extend(
        [
            "",
            "## Minimal divergence signatures",
            "",
            "| Signature | Minimized fixtures |",
            "|---|---|",
        ]
    )
    for sig, count in s["divergence_signatures"].items():
        lines.append(f"| {sig} | {count} |")
    lines.append("")
    return "\n".join(lines)


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def difference_sql(
    fixture_id: str,
    title: str,
    contract: EquivalenceContract,
    columns: list[str],
    first_divergence: dict[str, Any],
    minimal_history: dict[str, Any] | None = None,
) -> str:
    """Build a runnable DuckDB diagnostic query comparing incremental vs full.

    The incremental model materializes as ``main."<id>"`` and its full-rebuild
    twin as ``main."<id>__full"`` while a scenario database is retained.
    """
    inc = f"main.{_quote_ident(fixture_id)}"
    full = f"main.{_quote_ident(fixture_id + '__full')}"
    lines = [
        f"-- MergeAgain SQL difference for fixture {fixture_id}",
        f"-- {title}",
        f"-- Contract: mode={contract.mode} key={contract.key} "
        f"ignore_columns={contract.ignore_columns} retention={contract.retention}",
        f"-- First divergence: batch {first_divergence.get('batch')} "
        f"kind={first_divergence.get('signature')}",
        f"-- Summary: {first_divergence.get('summary', '')}",
    ]
    if minimal_history is not None:
        batches = minimal_history.get("batches", [])
        lines.append(
            f"-- Minimal history: {len(batches)} batch(es), "
            f"{sum(len(b.get('ops', [])) for b in batches)} operation(s)"
        )
    comp = first_divergence.get("comparison") or {}
    details = comp.get("details") or {}
    for key in (
        "missing",
        "extra",
        "missing_key_values",
        "extra_key_values",
        "changed",
        "duplicate_keys_incremental",
        "duplicate_keys_full",
    ):
        if key in details and details[key]:
            lines.append(f"-- observed {key}: {canonical_json(details[key])[:2000]}")
    lines.append(f"-- Incremental relation: {inc}")
    lines.append(f"-- Full-rebuild twin:    {full}")
    lines.append("")
    if not columns:
        lines.append("-- No column metadata (execution failed before comparison).")
        return "\n".join(lines) + "\n"
    if contract.mode == "exact":
        lines.extend(
            [
                "SELECT 'missing_from_incremental' AS difference, *",
                f"FROM (SELECT * FROM {full} EXCEPT ALL SELECT * FROM {inc})",
                "UNION ALL",
                "SELECT 'extra_in_incremental' AS difference, *",
                f"FROM (SELECT * FROM {inc} EXCEPT ALL SELECT * FROM {full});",
                "",
            ]
        )
        return "\n".join(lines)
    key_cols = [k for k in contract.key if k in columns]
    ignored = set(contract.ignore_columns)
    value_cols = [c for c in columns if c not in ignored and c not in key_cols]
    key_select = ", ".join(_quote_ident(k) for k in key_cols) or "1"
    key_join = " AND ".join(f"inc.{_quote_ident(k)} = full.{_quote_ident(k)}" for k in key_cols) or "TRUE"
    null_checks = " OR ".join(
        f"inc.{_quote_ident(k)} IS NULL OR full.{_quote_ident(k)} IS NULL" for k in key_cols
    ) or "FALSE"
    value_checks = " OR ".join(
        f"inc.{_quote_ident(c)} IS DISTINCT FROM full.{_quote_ident(c)}" for c in value_cols
    )
    where_parts = [null_checks] + ([value_checks] if value_checks else [])
    diff_select = ["'key_missing_or_values_differ' AS difference"]
    for k in key_cols:
        diff_select.append(f"coalesce(inc.{_quote_ident(k)}, full.{_quote_ident(k)}) AS {_quote_ident(k)}")
    for c in value_cols:
        diff_select.append(f"inc.{_quote_ident(c)} AS {_quote_ident('incremental_' + c)}")
        diff_select.append(f"full.{_quote_ident(c)} AS {_quote_ident('full_' + c)}")
    lines.extend(
        [
            "WITH inc AS (SELECT * FROM " + inc + "),",
            "full AS (SELECT * FROM " + full + "),",
            f"inc_dups AS (SELECT {key_select}, count(*) AS copies FROM inc "
            f"GROUP BY {key_select} HAVING count(*) > 1),",
            f"full_dups AS (SELECT {key_select}, count(*) AS copies FROM full "
            f"GROUP BY {key_select} HAVING count(*) > 1)",
            "SELECT 'duplicate_key_in_incremental' AS difference, * FROM inc_dups",
            "UNION ALL SELECT 'duplicate_key_in_full_rebuild' AS difference, * FROM full_dups",
            "UNION ALL SELECT " + ", ".join(diff_select),
            "FROM inc FULL OUTER JOIN full ON " + key_join,
            "WHERE " + " OR ".join(where_parts) + ";",
            "",
        ]
    )
    return "\n".join(lines)


def _sort_nested(value: Any) -> Any:
    """Recursively sort mapping keys so YAML export is cache-order independent."""
    if isinstance(value, dict):
        return {k: _sort_nested(value[k]) for k in sorted(value)}
    if isinstance(value, list):
        return [_sort_nested(v) for v in value]
    return value


def extract_columns(first_divergence: dict[str, Any] | None) -> list[str]:
    if not first_divergence:
        return []
    comp = first_divergence.get("comparison") or {}
    cols = (comp.get("details") or {}).get("columns")
    return list(cols) if isinstance(cols, list) else []


def write_reports(
    results: list[dict[str, Any]],
    out_dir: str | Path,
    *,
    engine: dict[str, Any],
    fixtures_by_id: dict[str, Fixture] | None = None,
) -> dict[str, list[str]]:
    """Write JSON/CSV/JUnit/Markdown plus minimal YAML and SQL difference files."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "fixtures").mkdir(parents=True, exist_ok=True)
    (out / "differences").mkdir(parents=True, exist_ok=True)
    results = sorted(results, key=lambda r: r["fixture_id"])
    written: dict[str, list[str]] = {
        "json": [],
        "csv": [],
        "junit": [],
        "markdown": [],
        "fixtures": [],
        "differences": [],
    }
    p = out / "corpus_results.json"
    p.write_text(corpus_json(results, engine), encoding="utf-8")
    written["json"].append(str(p))
    p = out / "results.csv"
    p.write_text(results_csv(results), encoding="utf-8")
    written["csv"].append(str(p))
    p = out / "junit.xml"
    p.write_text(junit_xml(results), encoding="utf-8")
    written["junit"].append(str(p))
    p = out / "summary.md"
    p.write_text(summary_markdown(results, engine), encoding="utf-8")
    written["markdown"].append(str(p))

    for r in results:
        minimal = r.get("minimal")
        if not minimal:
            continue
        fid = r["fixture_id"]
        fd = minimal["first_divergence"]
        contract_dict = r["equivalence"]
        contract = EquivalenceContract(
            mode=contract_dict["mode"],
            key=list(contract_dict.get("key", [])),
            ignore_columns=list(contract_dict.get("ignore_columns", [])),
            retention=contract_dict.get("retention", "none"),
            justification=contract_dict.get("justification", ""),
        )
        columns = extract_columns(fd)
        sql = difference_sql(
            fid,
            r["title"],
            contract,
            columns,
            fd,
            minimal_history=minimal["history"],
        )
        sql_path = out / "differences" / f"{fid}.difference.sql"
        sql_path.write_text(sql, encoding="utf-8")
        written["differences"].append(str(sql_path))
        if fixtures_by_id and fid in fixtures_by_id and fixtures_by_id[fid].kind == "defective":
            fx = fixtures_by_id[fid]
            from dataclasses import replace

            observed = _sort_nested(
                {
                    "first_divergence_batch": fd.get("batch"),
                    "signature": fd.get("signature"),
                    "summary": fd.get("summary"),
                    "incremental_rows": (fd.get("comparison") or {}).get("inc_rows"),
                    "full_rows": (fd.get("comparison") or {}).get("full_rows"),
                    "details": (fd.get("comparison") or {}).get("details"),
                    "minimization": minimal["minimization"],
                    "original_history_digest": minimal.get("original_history_digest"),
                }
            )
            exported = replace(
                fx,
                explicit_history=None,
                histories=[],
                observed=observed,
            )
            from .models import History

            history = History.from_dict(minimal["history"])
            yaml_text = dump_fixture_yaml(exported, history=history)
            fy = out / "fixtures" / f"{fid}.minimal.yaml"
            fy.write_text(yaml_text, encoding="utf-8")
            written["fixtures"].append(str(fy))
    return written


def render_comparison(comp: ComparisonResult) -> str:
    return comp.summary
