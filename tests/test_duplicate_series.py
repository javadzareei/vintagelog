"""Repeated IDs within one source must not become false observation revisions."""

from dataclasses import replace
from pathlib import Path

import pytest

from vintagelog.sources import load_config

ROOT = Path(__file__).resolve().parents[1]


def test_python_source_rejects_distinct_series_with_the_same_id() -> None:
    source = load_config(ROOT / "examples/quickstart.toml").registry["demo_index"]
    first = source.series[0]
    with pytest.raises(ValueError, match="demo_index.*duplicate series.*demo.index"):
        replace(source, series=(first, replace(first, field="other_value")))


def test_config_rejects_duplicate_series_ids(tmp_path: Path) -> None:
    config = (ROOT / "examples/quickstart.toml").read_text(encoding="utf-8")
    duplicate = config[config.index("[[sources.series]]"):].replace('field = "value"', 'field = "other"')
    path = tmp_path / "duplicate.toml"
    path.write_text(config + "\n" + duplicate, encoding="utf-8")
    with pytest.raises(ValueError, match="demo_index.*duplicate series.*demo.index"):
        load_config(path)


def test_distinct_series_in_one_source_are_preserved() -> None:
    source = load_config(ROOT / "examples/quickstart.toml").registry["demo_index"]
    first = source.series[0]
    second = replace(first, series="demo.other", field="other_value")
    assert replace(source, series=(first, second)).series == (first, second)
