from __future__ import annotations

import copy
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
FIXTURE_DIR = ROOT / "fixtures"


@pytest.fixture(scope="session")
def fixture_paths() -> list[Path]:
    return sorted(FIXTURE_DIR.glob("*.yaml"))


@pytest.fixture(scope="session")
def fixture_raw() -> dict[str, dict]:
    out = {}
    for path in sorted(FIXTURE_DIR.glob("*.yaml")):
        out[path.stem] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return out


@pytest.fixture
def fixture_data(fixture_raw) -> dict:
    return copy.deepcopy(fixture_raw["d01_strict_watermark_delete_insert"])
