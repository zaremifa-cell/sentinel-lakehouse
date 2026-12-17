"""Quarantine (Dead-Letter Queue) writer for failed Silver records."""

from __future__ import annotations

from pyspark.sql import DataFrame

from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import write_delta


def write_quarantine(
    quarantined_df: DataFrame,
    config: LakehouseConfig,
    table_name: str = "payments_quarantine",
    mode: str = "overwrite",
) -> int:
    """Persist quarantined rows with failure diagnostics into the Silver quarantine Delta table."""
    count = quarantined_df.count()
    write_delta(quarantined_df, config, layer="silver", table=table_name, mode=mode)
    return count
