"""Fixtures: every test gets its own copy of the invented world."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path

import pytest

from largest_banks import load, pipeline
from largest_banks.fetch import Fetcher
from largest_banks.settings import Settings
from world import FakeWeb, new_settings


@pytest.fixture
def settings() -> Settings:
    return new_settings()


@pytest.fixture
def web() -> FakeWeb:
    return FakeWeb()


@pytest.fixture
def database(settings: Settings, web: FakeWeb, tmp_path: Path) -> Iterator[sqlite3.Connection]:
    """The invented world after a complete run of the pipeline."""
    path = tmp_path / "banks.db"
    pipeline.run(settings, Fetcher(web.new_client(), tmp_path / "raw"), path)
    with closing(load.connect(path)) as connection:
        yield connection
