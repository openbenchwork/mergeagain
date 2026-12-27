from __future__ import annotations

import copy

import pytest

from mergeagain.compare import compare_rows
from mergeagain.models import (
    EquivalenceContract,
    FixtureError,
    parse_fixture_dict,
)

COLS = ["customer_id", "total_amount", "first_seen_seq"]


def test_exact_multiset_detects_missing_extra_and_changed():
    contract = EquivalenceContract(mode="exact", key=["customer_id"])
    equal = compare_rows([(1, 10), (2, 20)], [(2, 20), (1, 10)], ["customer_id", "amount"], contract)
    assert equal.equal and equal.signature == "equal" and "2 rows" in equal.summary

    missing = compare_rows([(1, 10)], [(1, 10), (2, 20)], ["customer_id", "amount"], contract)
    assert not missing.equal and missing.signature == "missing_rows"
    assert missing.details["missing_count"] == 1
    assert missing.details["extra_count"] == 0
    assert missing.details["missing"] == [[2, 20]]

    extra_dup = compare_rows(
        [(1, 10), (1, 10)], [(1, 10)], ["customer_id", "amount"], contract
    )
    assert extra_dup.signature == "extra_rows" and extra_dup.details["extra_count"] == 1

    changed = compare_rows([(1, 10)], [(1, 12)], ["customer_id", "amount"], contract)
    assert changed.signature == "row_mismatch"
    assert changed.details["missing"] == [[1, 12]]
    assert changed.details["extra"] == [[1, 10]]


def test_keyed_detects_duplicates_changed_missing_and_extra():
    contract = EquivalenceContract(mode="keyed", key=["customer_id"])
    ok = compare_rows([(1, 10, 1), (2, 20, 1)], [(2, 20, 1), (1, 10, 1)], COLS, contract)
    assert ok.equal and ok.signature == "equal"

    dup_inc = compare_rows([(1, 10, 1), (1, 10, 1)], [(1, 10, 1)], COLS, contract)
    assert dup_inc.signature == "duplicate_keys"
    assert dup_inc.details["duplicate_keys_incremental"] == [{"key": {"customer_id": 1}, "rows": 2}]
    assert dup_inc.details["duplicate_keys_full"] == []

    dup_full = compare_rows([(1, 10, 1)], [(1, 10, 1), (1, 10, 1)], COLS, contract)
    assert dup_full.signature == "duplicate_keys"

    changed = compare_rows([(1, 9, 1)], [(1, 10, 1)], COLS, contract)
    assert changed.signature == "changed_values"
    assert changed.details["changed"][0]["key"] == {"customer_id": 1}
    assert changed.details["changed"][0]["incremental"] == [1, 9, 1]
    assert changed.details["changed"][0]["full"] == [1, 10, 1]
    assert changed.details["changed"][0]["incremental_other_columns"] == ["total_amount", "first_seen_seq"]

    missing = compare_rows([(1, 10, 1)], [(1, 10, 1), (2, 20, 1)], COLS, contract)
    assert missing.signature == "missing_rows"
    assert missing.details["missing_key_values"] == [[2]]

    extra = compare_rows([(1, 10, 1), (2, 20, 1)], [(1, 10, 1)], COLS, contract)
    assert extra.signature == "extra_rows"

    mixed = compare_rows([(1, 9, 1), (3, 1, 1)], [(1, 10, 1), (2, 20, 1)], COLS, contract)
    assert mixed.signature == "key_mismatch"
    assert mixed.details["changed_keys"] == 1


def test_keyed_ignore_columns_and_nulls():
    contract = EquivalenceContract(
        mode="keyed",
        key=["customer_id"],
        ignore_columns=["first_seen_seq"],
        retention="declared_history",
        justification="history column",
    )
    comp = compare_rows([(1, 10, 99), (2, 20, 5)], [(1, 10, 1), (2, 20, 5)], COLS, contract)
    assert comp.equal, "ignored column differences must not cause divergence"
    assert "keyed values match" in comp.summary

    null_key_contract = EquivalenceContract(mode="keyed", key=["customer_id"])
    nulls = compare_rows([(None, 10, 1), (None, 20, 1)], [(None, 10, 1)], COLS, null_key_contract)
    assert not nulls.equal and nulls.signature == "duplicate_keys"

    with pytest.raises(ValueError, match="not present"):
        compare_rows(
            [(1, 2)], [(1, 2)], ["customer_id", "amount"],
            EquivalenceContract(mode="keyed", key=["missing"]),
        )
    with pytest.raises(ValueError, match="only supported with mode 'keyed'"):
        compare_rows([(1,)], [(1,)], ["customer_id"], EquivalenceContract(mode="exact", ignore_columns=["customer_id"]))


def test_contract_requires_explicit_history_contract(fixture_data):
    # Baseline fixture without history retention parses fine.
    fx = parse_fixture_dict(copy.deepcopy(fixture_data))
    assert fx.equivalence.retention == "none" and fx.history_retaining is False

    cases = []
    d = copy.deepcopy(fixture_data)
    d["history_retaining"] = True
    cases.append((d, "requires equivalence.retention"))

    d = copy.deepcopy(fixture_data)
    d["equivalence"] = {"mode": "keyed", "key": ["customer_id"], "retention": "declared_history",
                        "justification": "keeps history"}
    cases.append((d, "requires history_retaining: true"))

    d = copy.deepcopy(fixture_data)
    d["history_retaining"] = True
    d["equivalence"] = {"mode": "exact", "key": ["customer_id"], "retention": "declared_history",
                        "justification": "keeps history"}
    cases.append((d, "require an explicit keyed equivalence contract"))

    d = copy.deepcopy(fixture_data)
    d["history_retaining"] = True
    d["equivalence"] = {"mode": "keyed", "key": ["customer_id"], "retention": "declared_history"}
    cases.append((d, "non-empty equivalence.justification"))

    d = copy.deepcopy(fixture_data)
    d["equivalence"] = {"mode": "keyed", "key": ["customer_id"], "ignore_columns": ["amount"], "retention": "none"}
    cases.append((d, "ignore_columns requires a non-empty justification"))

    d = copy.deepcopy(fixture_data)
    d["equivalence"] = {"mode": "keyed", "key": [], "retention": "none"}
    cases.append((d, "equivalence.key is required"))

    d = copy.deepcopy(fixture_data)
    del d["equivalence"]
    cases.append((d, "equivalence contract is required"))

    for data, match in cases:
        with pytest.raises(FixtureError, match=match):
            parse_fixture_dict(data)

    valid = copy.deepcopy(fixture_data)
    valid["history_retaining"] = True
    valid["equivalence"] = {
        "mode": "keyed",
        "key": ["customer_id"],
        "ignore_columns": ["event_time"],
        "retention": "declared_history",
        "justification": "retains first-seen metadata",
    }
    ok = parse_fixture_dict(valid)
    assert ok.history_retaining and ok.equivalence.retention == "declared_history"


def test_fixture_validation_rejects_bad_inputs(fixture_data):
    bad = copy.deepcopy(fixture_data)
    bad["id"] = "Bad-ID"
    with pytest.raises(FixtureError, match="id must match"):
        parse_fixture_dict(bad)

    bad = copy.deepcopy(fixture_data)
    bad["strategy"] = "slowly_changing_dimension"
    with pytest.raises(FixtureError, match="strategy must be one of"):
        parse_fixture_dict(bad)

    bad = copy.deepcopy(fixture_data)
    bad["model"] = "{{ config(materialized='table') }}\nselect 1"
    with pytest.raises(FixtureError, match="must not declare its own config"):
        parse_fixture_dict(bad)

    bad = copy.deepcopy(fixture_data)
    bad["dataset"]["rows"].append(copy.deepcopy(bad["dataset"]["rows"][0]))
    with pytest.raises(FixtureError, match="duplicates source key"):
        parse_fixture_dict(bad)

    bad = copy.deepcopy(fixture_data)
    bad["dataset"]["columns"].append({"name": "_ingest_seq", "type": "integer"})
    with pytest.raises(FixtureError, match="reserved"):
        parse_fixture_dict(bad)

    bad = copy.deepcopy(fixture_data)
    bad["histories"][0]["batches"] = 1
    with pytest.raises(FixtureError, match="batches must be an integer >= 2"):
        parse_fixture_dict(bad)

    bad = copy.deepcopy(fixture_data)
    bad["histories"] = []
    with pytest.raises(FixtureError, match="histories must be a non-empty list"):
        parse_fixture_dict(bad)

    bad = copy.deepcopy(fixture_data)
    bad["unique_key"] = []
    with pytest.raises(FixtureError, match="unique_key list"):
        parse_fixture_dict(bad)

    bad = copy.deepcopy(fixture_data)
    bad["failure_pattern"] = ""
    with pytest.raises(FixtureError, match="failure_pattern is required"):
        parse_fixture_dict(bad)
