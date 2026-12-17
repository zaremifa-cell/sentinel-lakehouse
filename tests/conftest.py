"""Shared pytest fixtures providing a session-scoped local Delta-enabled SparkSession."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.spark_session import build_spark_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """Create one fast local SparkSession with Delta Lake extensions for the test suite."""
    warehouse_root = tmp_path_factory.mktemp("spark_session_root")
    cfg = LakehouseConfig(env="local", base_path=warehouse_root)
    cfg.ensure_local_dirs()
    session = build_spark_session(
        app_name="sentinel-lakehouse-tests",
        config=cfg,
        shuffle_partitions=2,
    )
    yield session
    session.stop()


@pytest.fixture()
def lakehouse_config(tmp_path: Path) -> LakehouseConfig:
    """Isolated per-test local Lakehouse directory and deterministic heuristic LLM mode."""
    cfg = LakehouseConfig(
        env="local",
        base_path=tmp_path / "lakehouse",
        llm_provider="heuristic",
        llm_api_key=None,
    )
    cfg.ensure_local_dirs()
    return cfg
