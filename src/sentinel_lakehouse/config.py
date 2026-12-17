"""Typed runtime configuration supporting local Delta paths and Databricks Unity Catalog."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class LakehouseConfig(BaseSettings):
    """Configuration for Sentinel Lakehouse execution across local and Databricks environments."""

    model_config = SettingsConfigDict(
        env_prefix="SENTINEL_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    env: Literal["local", "databricks"] = Field(
        default="local",
        description="Execution target: 'local' uses filesystem Delta tables; 'databricks' uses Unity Catalog.",
    )
    base_path: Path = Field(
        default=Path("./data/lakehouse"),
        description="Root path for raw landing files, Delta tables, and checkpoints in local mode.",
    )
    catalog: str = Field(
        default="sentinel_dev",
        description="Unity Catalog name used when env='databricks'.",
    )
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    gold_schema: str = "gold"
    ops_schema: str = "ops"

    # LLM / AI Settings
    llm_provider: Literal["auto", "openai_compat", "heuristic"] = Field(
        default="auto",
        description="'auto' uses OpenAI-compatible API if api_key is set, otherwise deterministic heuristic fallback.",
    )
    llm_api_key: str | None = Field(default=None)
    llm_base_url: str = Field(default="https://api.openai.com/v1")
    llm_model: str = Field(default="gpt-4o-mini")
    llm_timeout_seconds: float = Field(default=20.0)
    llm_max_items_per_run: int = Field(
        default=100,
        ge=1,
        le=10_000,
        description="Cost guardrail capping LLM API calls per batch run.",
    )

    # Streaming & fraud thresholds
    velocity_window_minutes: int = Field(default=10, ge=1)
    velocity_tx_threshold: int = Field(default=4, ge=2)
    velocity_amount_eur_threshold: float = Field(default=3_000.0, gt=0)
    watermark_delay_minutes: int = Field(default=15, ge=1)

    @property
    def landing_path(self) -> Path:
        return self.base_path / "landing"

    @property
    def checkpoints_path(self) -> Path:
        return self.base_path / "checkpoints"

    @property
    def reports_path(self) -> Path:
        return self.base_path / "reports"

    def table_path(self, layer: str, table_name: str) -> str:
        """Return filesystem path for a Delta table in local mode."""
        return str((self.base_path / layer / table_name).resolve())

    def uc_table_name(self, layer: str, table_name: str) -> str:
        """Return Unity Catalog 3-level table identifier."""
        schema_map = {
            "bronze": self.bronze_schema,
            "silver": self.silver_schema,
            "gold": self.gold_schema,
            "ops": self.ops_schema,
        }
        schema = schema_map.get(layer, layer)
        return f"{self.catalog}.{schema}.{table_name}"

    def checkpoint_dir(self, pipeline_name: str) -> str:
        return str((self.checkpoints_path / pipeline_name).resolve())

    def ensure_local_dirs(self) -> None:
        """Create local directory skeleton if running in local mode."""
        for sub in ("landing", "bronze", "silver", "gold", "ops", "checkpoints", "reports"):
            (self.base_path / sub).mkdir(parents=True, exist_ok=True)
