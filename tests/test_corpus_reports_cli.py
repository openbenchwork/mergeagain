from __future__ import annotations

import csv
import json
import xml.etree.ElementTree as ET
from dataclasses import replace

import pytest

from mergeagain import cli, runner
from mergeagain.executor import ExecutionResult
from mergeagain.history import generate_history
from mergeagain.models import (
    load_fixture_file,
    load_fixtures,
    parse_fixture_dict,
)
from mergeagain.reports import write_reports


def test_corpus_contains_20_defective_and_20_control_fixtures():
    fixtures = load_fixtures(["fixtures"])
    assert len(fixtures) == 40
    defective = [f for f in fixtures if f.kind == "defective"]
    controls = [f for f in fixtures if f.kind == "control"]
    assert len(defective) == 20 and len(controls) == 20
    assert all(f.failure_pattern != "none" for f in defective)
    assert all(f.failure_pattern == "none" for f in controls)
    patterns = {f.failure_pattern for f in defective}
    assert len(patterns) >= 10
    for strategy in ("append", "delete+insert", "merge"):
        assert any(f.strategy == strategy for f in defective)
        assert any(f.strategy == strategy for f in controls)
    # Every configured history generates valid, multi-batch histories.
    total_specs = 0
    for fx in fixtures:
        assert fx.histories or fx.explicit_history is not None
        for spec in fx.histories:
            total_specs += 1
            history = generate_history(fx, spec)
            assert len(history.batches) >= 2
            assert history.total_ops() >= 2
            assert all(b.ops for b in history.batches)
            assert history == history.normalize()
    assert total_specs == 100
    # At least one declared-history model exists; all others declare retention none.
    declared = [f for f in fixtures if f.history_retaining]
    assert len(declared) >= 1
    for fx in declared:
        assert fx.equivalence.retention == "declared_history"
        assert fx.equivalence.mode == "keyed"
        assert fx.equivalence.ignore_columns
        assert len(fx.equivalence.justification) > 20
    assert all(not f.history_retaining for f in fixtures if f not in declared)
    assert all(f.equivalence.retention == "none" for f in fixtures if f not in declared)


def test_checked_in_reports_are_consistent_with_fixtures():
    from pathlib import Path

    root = Path(__file__).resolve().parent.parent
    data = json.loads((root / "reports" / "corpus_results.json").read_text())
    fixtures = load_fixtures([str(root / "fixtures")])
    assert data["schema_version"] == 1
    assert data["engine"]["dbt_core"] == "1.12.8"
    assert data["engine"]["dbt_duckdb"] == "1.12.0"
    assert data["engine"]["duckdb"] == "2.0.1"
    summary = data["summary"]
    assert summary["fixtures_total"] == 40
    assert summary["defective_detected"] == 20 and summary["controls_clean"] == 20
    assert summary["fixtures_expectation_met"] == 40
    assert summary["histories_run"] == 100
    assert summary["minimized_fixtures"] == 20
    assert {f["fixture_id"] for f in data["fixtures"]} == {f.id for f in fixtures}
    assert all(f["expectation_met"] for f in data["fixtures"])
    minimal_files = sorted((root / "reports" / "fixtures").glob("*.minimal.yaml"))
    assert len(minimal_files) == 20
    for p in minimal_files:
        reloaded = load_fixture_file(p)
        assert reloaded.explicit_history is not None
        assert len(reloaded.explicit_history.batches) == 2
        assert reloaded.kind == "defective"
    assert len(list((root / "reports" / "differences").glob("*.difference.sql"))) == 20
    suite = ET.parse(root / "reports" / "junit.xml").getroot()
    assert suite.attrib["tests"] == "40" and suite.attrib["failures"] == "0"
    probe = json.loads((root / "reports" / "adapter_behavior.json").read_text())
    assert len(probe["cases"]) == 6
    assert all(step["success"] for case in probe["cases"] for step in case["steps"])
    csv_rows = list(csv.DictReader((root / "reports" / "results.csv").read_text().splitlines()))
    assert len(csv_rows) == 40 and all(r["expectation_met"] == "True" for r in csv_rows)


def test_fixture_fingerprint_and_yaml_roundtrip(fixture_data):
    fx = parse_fixture_dict(fixture_data)
    assert fx.fingerprint() == parse_fixture_dict(fixture_data).fingerprint()
    changed = replace(fx, model_sql=fx.model_sql + "\n-- comment\n")
    assert changed.fingerprint() != fx.fingerprint()

    from mergeagain.models import dump_fixture_yaml

    text = dump_fixture_yaml(fx)
    reloaded = parse_fixture_dict(__import__("yaml").safe_load(text))
    assert reloaded.id == fx.id
    assert reloaded.dataset.rows == fx.dataset.rows
    assert reloaded.histories == fx.histories
    assert reloaded.model_sql == fx.model_sql
    assert reloaded.equivalence == fx.equivalence

    history = generate_history(fx, fx.histories[0])
    text2 = dump_fixture_yaml(fx, history=history)
    reloaded2 = parse_fixture_dict(__import__("yaml").safe_load(text2))
    assert reloaded2.histories == []
    assert reloaded2.explicit_history is not None
    assert reloaded2.explicit_history.canonical() == history.canonical()
    assert json.dumps(reloaded2.explicit_history.to_dict()) == json.dumps(history.to_dict())


def _fake_outcome(fid: str, kind: str, *, detected: bool, expected: bool, minimal=None):
    fd = {
        "batch": 2,
        "equal": False,
        "signature": "extra_rows",
        "summary": "row multisets differ",
        "comparison": {
            "equal": False,
            "signature": "extra_rows",
            "summary": "row multisets differ",
            "inc_rows": 2,
            "full_rows": 1,
            "details": {
                "columns": ["customer_id", "total_amount"],
                "missing": [],
                "extra": [[1, 10]],
                "missing_count": 0,
                "extra_count": 1,
            },
        },
        "execution_error": None,
    }
    history_rec = {
        "label": "chronological, batches=3, seed=1",
        "spec": {"generator": "chronological", "seed": 1, "batches": 3, "params": {}},
        "history": {"batches": [{"ops": [{"op": "delete", "key": {"id": 1}}]}]},
        "status": "diverged" if detected else "equivalent",
        "executed_batches": 2 if detected else 3,
        "total_batches": 3,
        "first_divergence": fd if detected else None,
        "history_digest": "deadbeef",
    }
    return {
        "fixture_id": fid,
        "title": f"Fixture {fid}",
        "kind": kind,
        "failure_pattern": "some_pattern" if kind == "defective" else "none",
        "strategy": "delete+insert",
        "unique_key": ["customer_id"],
        "history_retaining": False,
        "equivalence": {
            "mode": "exact",
            "key": ["customer_id"],
            "ignore_columns": [],
            "retention": "none",
            "justification": "",
        },
        "notes": "",
        "histories": [history_rec],
        "detected": detected,
        "expectation_met": expected,
        "minimal": minimal,
    }


def _fake_minimal():
    history = {
        "batches": [
            {
                "ops": [
                    {
                        "op": "upsert",
                        "row": {
                            "id": 2,
                            "customer_id": 2,
                            "amount": 20,
                            "event_time": "2024-01-02 10:00:00",
                        },
                    }
                ]
            },
            {
                "ops": [
                    {
                        "op": "upsert",
                        "row": {
                            "id": 1,
                            "customer_id": 1,
                            "amount": 10,
                            "event_time": "2024-01-01 10:00:00",
                        },
                    }
                ]
            },
        ]
    }
    return {
        "history": history,
        "first_divergence": _fake_outcome("x", "defective", detected=True, expected=True)["histories"][0][
            "first_divergence"
        ],
        "executed_batches": 2,
        "total_batches": 2,
        "minimization": {
            "algorithm": "ddmin",
            "initial_batches": 3,
            "initial_ops": 5,
            "minimal_batches": 2,
            "minimal_ops": 2,
            "oracle_calls": 9,
            "oracle_unique_evaluations": 4,
        },
        "original_label": "chronological",
        "original_spec": {"generator": "chronological", "seed": 1, "batches": 3, "params": {}},
        "original_history_digest": "deadbeef",
        "original_batches": 3,
        "original_ops": 5,
    }


def test_reports_generation_is_deterministic_and_parseable(tmp_path, fixture_data):
    fx = parse_fixture_dict(fixture_data)
    results = [
        _fake_outcome(fx.id, "defective", detected=True, expected=True, minimal=_fake_minimal()),
        _fake_outcome("ctrl_clean", "control", detected=False, expected=True),
    ]
    engine = {"dbt_core": "1.12.8", "dbt_duckdb": "1.12.0", "duckdb": "2.0.1",
              "mergeagain": "0.1.0", "engine_schema": 1}
    out1 = tmp_path / "r1"
    out2 = tmp_path / "r2"
    written1 = write_reports(results, out1, engine=engine, fixtures_by_id={fx.id: fx})
    write_reports(list(reversed(results)), out2, engine=engine, fixtures_by_id={fx.id: fx})
    files1 = sorted(p.relative_to(out1) for p in out1.rglob("*") if p.is_file())
    files2 = sorted(p.relative_to(out2) for p in out2.rglob("*") if p.is_file())
    assert files1 == files2
    for rel in files1:
        assert (out1 / rel).read_bytes() == (out2 / rel).read_bytes(), f"non-deterministic {rel}"

    data = json.loads((out1 / "corpus_results.json").read_text())
    assert data["schema_version"] == 1
    assert data["summary"]["defective_detected"] == 1
    assert data["summary"]["controls_clean"] == 1
    assert data["summary"]["fixtures_expectation_met"] == 2
    assert [f["fixture_id"] for f in data["fixtures"]] == ["ctrl_clean", fx.id]

    rows = list(csv.DictReader((out1 / "results.csv").read_text().splitlines()))
    assert len(rows) == 2
    defective_row = next(r for r in rows if r["fixture_id"] == fx.id)
    assert defective_row["minimal_batches"] == "2" and defective_row["oracle_calls"] == "9"
    assert defective_row["expectation_met"] == "True"
    control_row = next(r for r in rows if r["fixture_id"] == "ctrl_clean")
    assert control_row["minimal_batches"] == ""

    md = (out1 / "summary.md").read_text()
    assert "# MergeAgain corpus report" in md
    assert "Defective detected | 1 / 1" in md
    assert "Equivalent controls clean | 1 / 1" in md
    assert fx.id in md and "ctrl_clean" in md
    assert "202" not in md.split("Pinned engine")[0]

    suite = ET.parse(out1 / "junit.xml").getroot()
    assert suite.attrib["tests"] == "2" and suite.attrib["failures"] == "0"
    cases = suite.findall("testcase")
    assert {c.attrib["name"] for c in cases} == {fx.id, "ctrl_clean"}
    assert all(c.find("failure") is None for c in cases)
    d01_case = next(c for c in cases if c.attrib["name"] == fx.id)
    system_out = d01_case.find("system-out").text
    assert "minimal: batches 3->2, ops 5->2, oracle_calls=9, unique_evaluations=4" in system_out
    assert "ctrl_clean" in (out1 / "junit.xml").read_text()

    minimal_path = out1 / "fixtures" / f"{fx.id}.minimal.yaml"
    assert str(minimal_path) in written1["fixtures"]
    reloaded = load_fixture_file(minimal_path)
    assert reloaded.explicit_history is not None
    assert len(reloaded.explicit_history.batches) == 2
    assert reloaded.observed["first_divergence_batch"] == 2
    assert reloaded.observed["minimization"]["minimal_ops"] == 2

    sql = (out1 / "differences" / f"{fx.id}.difference.sql").read_text()
    assert "EXCEPT ALL" in sql
    assert "missing_from_incremental" in sql
    assert "Minimal history: 2 batch(es), 2 operation(s)" in sql
    assert "observed extra" in sql


def test_reports_keyed_sql_and_junit_failures(tmp_path):
    d17 = load_fixture_file("fixtures/d17_merge_duplicate_source_keys.yaml")
    keyed = _fake_outcome("d17_merge_duplicate_source_keys", "defective", detected=True, expected=True)
    keyed["equivalence"] = d17.equivalence.to_dict()
    keyed["minimal"] = _fake_minimal()
    keyed["minimal"]["first_divergence"]["comparison"]["details"] = {
        "columns": ["customer_id", "id", "amount", "event_time"],
        "duplicate_keys_incremental": [{"key": {"customer_id": 2}, "rows": 2}],
        "duplicate_keys_full": [],
    }
    control_bad = _fake_outcome("ctrl_bad", "control", detected=True, expected=False)
    defective_missed = _fake_outcome("d_missed", "defective", detected=False, expected=False)
    out = tmp_path / "r"
    write_reports([keyed, control_bad, defective_missed], out, engine={"dbt_core": "1.12.8"})
    sql = (out / "differences" / "d17_merge_duplicate_source_keys.difference.sql").read_text()
    assert "FULL OUTER JOIN" in sql
    assert "IS DISTINCT FROM" in sql
    assert "duplicate_key_in_incremental" in sql
    assert "key_missing_or_values_differ" in sql
    assert "observed duplicate_keys_incremental" in sql

    suite = ET.parse(out / "junit.xml").getroot()
    assert suite.attrib["tests"] == "3" and suite.attrib["failures"] == "2"
    failures = {c.attrib["name"]: c.find("failure").attrib["message"] for c in suite.findall("testcase") if c.find("failure") is not None}
    assert set(failures) == {"ctrl_bad", "d_missed"}
    assert "control fixture diverged" in failures["ctrl_bad"]
    assert "defective fixture was not detected" in failures["d_missed"]
    summary = json.loads((out / "corpus_results.json").read_text())["summary"]
    assert summary["fixtures_expectation_met"] == 1
    assert summary["defective_detected"] == 1 and summary["controls_clean"] == 0


def test_runner_classification_with_fake_executor(monkeypatch):
    defective = load_fixture_file("fixtures/d09_batch_aggregate_delete_insert.yaml")
    control = load_fixture_file("fixtures/ctrl_affected_delete_insert.yaml")
    calls = []

    def fake_run_history(fixture, history, *, runtime_dir=".runtime", use_cache=True, keep_db=False):
        calls.append((fixture.id, len(history.batches), history.total_ops()))
        diverged = fixture.kind == "defective"
        fd = None
        if diverged:
            fd = {
                "batch": 2,
                "equal": False,
                "signature": "row_mismatch",
                "summary": "fake divergence",
                "comparison": {"equal": False, "signature": "row_mismatch", "summary": "fake",
                               "inc_rows": 1, "full_rows": 2, "details": {"columns": ["customer_id", "total_amount"]}},
                "execution_error": None,
            }
        return ExecutionResult(
            fixture_id=fixture.id,
            history_digest=f"{len(history.batches)}-{history.total_ops()}",
            status="diverged" if diverged else "equivalent",
            executed_batches=2 if diverged else len(history.batches),
            total_batches=len(history.batches),
            batches=[fd] if fd else [],
            first_divergence=fd,
        )

    monkeypatch.setattr(runner, "run_history", fake_run_history)
    res_def = runner.run_fixture(defective, runtime_dir="unused", minimize=True, algorithm="ddmin")
    assert res_def["detected"] is True and res_def["expectation_met"] is True
    assert len(res_def["histories"]) == 1  # stops after the first divergence
    assert res_def["minimal"]["minimization"]["minimal_batches"] == 2
    assert res_def["minimal"]["minimization"]["minimal_ops"] == 2
    assert res_def["minimal"]["first_divergence"]["batch"] == 2
    assert res_def["minimal"]["original_batches"] == len(generate_history(defective, defective.histories[0]).batches)

    calls.clear()
    res_ctrl = runner.run_fixture(control, runtime_dir="unused", minimize=True)
    assert res_ctrl["detected"] is False and res_ctrl["expectation_met"] is True
    assert res_ctrl["minimal"] is None
    assert len(res_ctrl["histories"]) == len(control.histories)
    assert len(calls) == len(control.histories)

    # A diverging control is reported as an unmet expectation, not silently passed.
    def diverging_control(fixture, history, *, runtime_dir=".runtime", use_cache=True, keep_db=False):
        return fake_run_history(defective, history, runtime_dir=runtime_dir, use_cache=use_cache)

    monkeypatch.setattr(runner, "run_history", diverging_control)
    res_bad = runner.run_fixture(control, runtime_dir="unused", minimize=False)
    assert res_bad["detected"] is True and res_bad["expectation_met"] is False
    assert res_bad["minimal"] is None

    # run_corpus preserves input order.
    monkeypatch.setattr(runner, "run_history", fake_run_history)
    ordered = runner.run_corpus([control, defective], runtime_dir="unused", minimize=False)
    assert [r["fixture_id"] for r in ordered] == [control.id, defective.id]


def test_cli_validate_generate_and_errors(tmp_path, capsys):
    assert cli.main(["validate", "fixtures"]) == 0
    out = capsys.readouterr().out
    assert "40 fixtures (20 defective, 20 control)" in out
    assert "100 history definition(s) validated" in out

    fx_path = "fixtures/d04_inclusive_watermark_append.yaml"
    assert cli.main(["generate", fx_path, "--format", "json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["fixture_id"] == "d04_inclusive_watermark_append"
    assert len(payload["history"]["batches"]) == 4
    assert "equal_timestamps" in payload["label"]

    assert cli.main(["generate", fx_path, "--format", "yaml"]) == 0
    assert "batches:" in capsys.readouterr().out

    out_file = tmp_path / "generated.yaml"
    assert cli.main(["generate", fx_path, "--out", str(out_file)]) == 0
    fx = load_fixture_file(out_file)
    assert fx.explicit_history is not None and len(fx.explicit_history.batches) == 4
    assert cli.main(["validate", str(out_file)]) == 0
    capsys.readouterr()

    assert cli.main(["generate", fx_path, "--index", "5"]) == 1
    assert "--index 5 out of range" in capsys.readouterr().err

    bad_file = tmp_path / "bad.yaml"
    bad_file.write_text("id: Bad\n", encoding="utf-8")
    assert cli.main(["validate", str(bad_file)]) == 1
    assert "ERROR:" in capsys.readouterr().err

    assert cli.main(["validate", str(tmp_path / "missing.yaml")]) == 1
    assert "fixture path not found" in capsys.readouterr().err


def test_load_fixtures_rejects_duplicate_ids(tmp_path, fixture_data):
    from mergeagain.models import FixtureError, dump_fixture_yaml

    fx = parse_fixture_dict(fixture_data)
    p1 = tmp_path / "a.yaml"
    p2 = tmp_path / "b.yaml"
    p1.write_text(dump_fixture_yaml(fx), encoding="utf-8")
    p2.write_text(dump_fixture_yaml(fx), encoding="utf-8")
    with pytest.raises(FixtureError, match="duplicate fixture id"):
        load_fixtures([str(p1), str(p2)])
    with pytest.raises(FixtureError, match="no fixture files found"):
        empty = tmp_path / "empty"
        empty.mkdir()
        load_fixtures([str(empty)])
