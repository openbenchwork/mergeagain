from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from dataclasses import replace

import pytest

from mergeagain import cli
from mergeagain.executor import (
    engine_versions,
    run_full_refresh_pair,
    run_history,
)
from mergeagain.history import generate_history
from mergeagain.models import EquivalenceContract, load_fixture_file
from mergeagain.probe import run_adapter_probe
from mergeagain.runner import run_fixture

pytestmark = pytest.mark.live


def _fx(fid: str):
    return load_fixture_file(f"fixtures/{fid}.yaml")


def test_live_control_stays_equivalent(tmp_path):
    fx = _fx("ctrl_affected_delete_insert")
    specs = [h for h in fx.histories if h.generator in ("late_arrival", "equal_timestamps")]
    assert len(specs) == 2
    for spec in specs:
        history = generate_history(fx, spec)
        result = run_history(fx, history, runtime_dir=tmp_path / "rt", use_cache=False)
        assert result.status == "equivalent", result.first_divergence
        assert result.executed_batches == len(history.batches)
        assert result.total_batches == len(history.batches)
        assert result.first_divergence is None
        assert all(b["equal"] for b in result.batches)
        assert result.engine["dbt_core"] == engine_versions()["dbt_core"]


def test_live_defective_detected_and_minimized(tmp_path):
    fx = _fx("d19_missing_unique_key_delete_insert")
    out = run_fixture(fx, runtime_dir=tmp_path / "rt", minimize=True, use_cache=False)
    assert out["detected"] is True and out["expectation_met"] is True
    first = out["histories"][0]
    assert first["status"] == "diverged"
    assert first["first_divergence"]["batch"] == 2
    assert first["first_divergence"]["signature"] == "extra_rows"
    minimal = out["minimal"]
    assert minimal["minimization"]["minimal_batches"] == 2
    assert minimal["minimization"]["minimal_ops"] == 2
    assert minimal["minimization"]["oracle_unique_evaluations"] >= 2
    assert minimal["first_divergence"]["batch"] == 2
    assert minimal["first_divergence"]["signature"] == "extra_rows"
    assert sum(len(b["ops"]) for b in minimal["history"]["batches"]) == 2


def test_live_sequential_scenarios_and_cache(tmp_path):
    rt = tmp_path / "rt"
    d09 = _fx("d09_batch_aggregate_delete_insert")
    ctrl = _fx("ctrl_affected_merge")
    h1 = generate_history(d09, d09.histories[0])
    r1 = run_history(d09, h1, runtime_dir=rt, use_cache=False)
    assert r1.status == "diverged" and r1.executed_batches == 2 and r1.first_divergence["batch"] == 2
    h2 = generate_history(ctrl, ctrl.histories[0])
    r2 = run_history(ctrl, h2, runtime_dir=rt, use_cache=False)
    assert r2.status == "equivalent" and r2.executed_batches == 4
    assert not r2.cached
    r3 = run_history(ctrl, h2, runtime_dir=rt, use_cache=True)
    assert r3.cached is True
    assert r3.status == r2.status and r3.history_digest == r2.history_digest
    assert len(list((rt / "cache").glob("*.json"))) == 2
    assert not list((rt / "scenarios").iterdir())


def test_live_full_refresh_twin_matches_dbt_full_refresh(tmp_path):
    cases = [
        ("ctrl_affected_merge", "late_arrival"),
        ("ctrl_full_recompute_merge_cleanup", "hard_delete"),
    ]
    for fid, generator in cases:
        fx = _fx(fid)
        spec = next(h for h in fx.histories if h.generator == generator)
        history = generate_history(fx, spec)
        comparison, columns, inc_rows, full_rows = run_full_refresh_pair(
            fx, history, runtime_dir=tmp_path / "rt"
        )
        assert comparison.equal, (fid, comparison.summary)
        assert inc_rows == full_rows and len(inc_rows) > 0
        assert "customer_id" in columns


def test_live_history_retaining_contract_changes_verdict(tmp_path):
    rt = tmp_path / "rt"
    fx = _fx("ctrl_history_retaining_first_seen")
    spec = next(h for h in fx.histories if h.generator == "correction")
    history = generate_history(fx, spec)
    declared = run_history(fx, history, runtime_dir=rt, use_cache=False)
    assert declared.status == "equivalent", declared.first_divergence
    assert fx.history_retaining and fx.equivalence.ignore_columns == ["first_seen_seq"]

    strict_contract = EquivalenceContract(
        mode="keyed", key=["customer_id"], ignore_columns=[], retention="none", justification=""
    )
    strict_fx = replace(fx, equivalence=strict_contract, history_retaining=False)
    strict = run_history(strict_fx, history, runtime_dir=rt, use_cache=False)
    assert strict.status == "diverged"
    assert strict.first_divergence["signature"] == "changed_values"
    changed = strict.first_divergence["comparison"]["details"]["changed"]
    assert changed and changed[0]["key"] == {"customer_id": 1}
    # Values are [customer_id, total_amount, first_seen_seq]; the business
    # total matches and only the ignored first_seen_seq column differs.
    assert changed[0]["incremental"][0] == changed[0]["full"][0] == 1
    assert changed[0]["incremental"][1] == changed[0]["full"][1]
    assert changed[0]["incremental"][2] != changed[0]["full"][2]


def test_live_adapter_probe_behaviors(tmp_path):
    report = run_adapter_probe(tmp_path / "rt")
    cases = {c["name"]: c for c in report["cases"]}
    assert len(cases) == 6
    for case in cases.values():
        assert all(step["success"] for step in case["steps"]), case["name"]

    merge_nokey = cases["merge_without_unique_key"]
    assert "ON (FALSE)" in merge_nokey["compiled_sql"]
    assert len(merge_nokey["rows_after_each_successful_step"][-1]) == 2

    delins_nokey = cases["delete_insert_without_unique_key"]
    assert "delete from" not in delins_nokey["compiled_sql"].lower()
    assert delins_nokey["compiled_sql"].strip().lower().startswith("insert into")
    assert len(delins_nokey["rows_after_each_successful_step"][-1]) == 2

    dup_new = cases["merge_duplicate_source_keys_new_key"]
    assert "ON (DBT_INTERNAL_SOURCE.customer_id = DBT_INTERNAL_DEST.customer_id)" in dup_new["compiled_sql"]
    rows = dup_new["rows_after_each_successful_step"][-1]
    assert len(rows) == 3
    assert sum(1 for row in rows if row[0] == 2) == 2

    dup_existing = cases["merge_duplicate_source_keys_existing_key"]
    rows = dup_existing["rows_after_each_successful_step"][-1]
    assert len(rows) == 1 and rows[0][0] == 1
    assert rows[0][1] in (2, 3)  # one of the duplicate source rows silently wins

    delins_dup = cases["delete_insert_duplicate_source_keys_existing_key"]
    rows = delins_dup["rows_after_each_successful_step"][-1]
    assert len(rows) == 2 and [row[0] for row in rows] == [1, 1]
    assert "delete from" in delins_dup["compiled_sql"].lower()

    composite = cases["merge_composite_unique_key"]
    assert "DBT_INTERNAL_SOURCE.event_day = DBT_INTERNAL_DEST.event_day" in composite["compiled_sql"]
    assert composite["rows_after_each_successful_step"][-1][-1][2] == 20


def test_live_cli_check_json(tmp_path, capsys):
    rt = tmp_path / "rt"
    rc = cli.main(
        [
            "check",
            "fixtures/d19_missing_unique_key_delete_insert.yaml",
            "--runtime-dir",
            str(rt),
            "--json",
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert len(payload) == 1
    row = payload[0]
    assert row["detected"] is True and row["expectation_met"] is True
    assert row["minimal"]["minimization"]["minimal_batches"] == 2


def test_live_greedy_minimization_reproduces(tmp_path):
    fx = _fx("d04_inclusive_watermark_append")
    out = run_fixture(
        fx, runtime_dir=tmp_path / "rt", minimize=True, algorithm="greedy", use_cache=False
    )
    assert out["detected"] is True
    minimal = out["minimal"]
    assert minimal["minimization"]["algorithm"] == "greedy"
    assert minimal["minimization"]["minimal_batches"] == 2
    assert minimal["minimization"]["minimal_ops"] == 2
    assert minimal["first_divergence"]["batch"] == 2
    assert minimal["first_divergence"]["signature"] == "extra_rows"


def test_live_cli_corpus_smoke_reports(tmp_path, capsys):
    rt = tmp_path / "rt"
    paths = [
        "fixtures/d04_inclusive_watermark_append.yaml",
        "fixtures/d19_missing_unique_key_delete_insert.yaml",
        "fixtures/ctrl_affected_merge.yaml",
        "fixtures/ctrl_append_latest_batch_immutable.yaml",
    ]
    out = tmp_path / "reports"
    argv = ["corpus", *paths, "--out", str(out), "--runtime-dir", str(rt)]
    assert cli.main(argv) == 0
    stdout = capsys.readouterr().out
    assert "defective detected 2/2, controls clean 2/2" in stdout

    for name in ("corpus_results.json", "results.csv", "junit.xml", "summary.md"):
        assert (out / name).is_file()
    data = json.loads((out / "corpus_results.json").read_text())
    assert data["summary"]["fixtures_total"] == 4
    assert data["summary"]["defective_detected"] == 2
    assert data["summary"]["controls_clean"] == 2
    assert data["summary"]["fixtures_expectation_met"] == 4
    assert data["summary"]["minimized_fixtures"] == 2
    suite = ET.parse(out / "junit.xml").getroot()
    assert suite.attrib["tests"] == "4" and suite.attrib["failures"] == "0"
    minimal_files = sorted((out / "fixtures").glob("*.minimal.yaml"))
    assert len(minimal_files) == 2
    for p in minimal_files:
        fx = load_fixture_file(p)
        assert fx.explicit_history is not None and 2 <= len(fx.explicit_history.batches) <= 4
        assert fx.observed["minimization"]["minimal_batches"] == 2
        # Round-trip check: the exported minimal YAML hashes to the same
        # scenario cache entry that was just executed and still diverges.
        replay = run_history(fx, fx.explicit_history, runtime_dir=rt, use_cache=True)
        assert replay.cached is True
        assert replay.diverged is True
    assert len(list((out / "differences").glob("*.difference.sql"))) == 2

    # Re-running with warm cache reproduces byte-identical reports.
    out2 = tmp_path / "reports2"
    assert cli.main(["corpus", *paths, "--out", str(out2), "--runtime-dir", str(rt)]) == 0
    capsys.readouterr()
    for rel in (
        "corpus_results.json",
        "results.csv",
        "junit.xml",
        "summary.md",
        "fixtures/d04_inclusive_watermark_append.minimal.yaml",
        "differences/d19_missing_unique_key_delete_insert.difference.sql",
    ):
        assert (out / rel).read_bytes() == (out2 / rel).read_bytes(), rel
