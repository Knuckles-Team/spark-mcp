"""CONN-SPARK-MCP-SPARK4-R005: only pyspark-client builds from source."""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

pytestmark = pytest.mark.spec("CONN-SPARK-MCP-SPARK4-R005")

PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"


def test_only_pyspark_client_builds_from_source() -> None:
    data = tomllib.loads(PYPROJECT.read_text())
    assert data["tool"]["pipelines"]["allow-source-build"] == ["pyspark-client"]
