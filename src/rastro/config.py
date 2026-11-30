"""Runtime settings, read from environment variables (12-factor style)."""

from __future__ import annotations

import os
from dataclasses import dataclass, replace
from pathlib import Path

LAKE_FORMATS = ("parquet", "delta")


@dataclass(frozen=True, slots=True)
class Settings:
    data_dir: Path = Path("data")
    lake_format: str = "parquet"
    kafka_bootstrap: str = "localhost:9092"
    pg_dsn: str | None = None
    spark_master: str = "local[*]"
    shuffle_partitions: int = 8

    def __post_init__(self) -> None:
        if self.lake_format not in LAKE_FORMATS:
            raise ValueError(f"lake_format must be one of {LAKE_FORMATS}")

    @classmethod
    def from_env(cls, **overrides: object) -> Settings:
        env = os.environ
        base = cls(
            data_dir=Path(env.get("RASTRO_DATA_DIR", "data")),
            lake_format=env.get("RASTRO_LAKE_FORMAT", "parquet"),
            kafka_bootstrap=env.get("RASTRO_KAFKA_BOOTSTRAP", "localhost:9092"),
            pg_dsn=env.get("RASTRO_PG_DSN") or None,
            spark_master=env.get("RASTRO_SPARK_MASTER", "local[*]"),
            shuffle_partitions=int(env.get("RASTRO_SHUFFLE_PARTITIONS", "8")),
        )
        clean = {k: v for k, v in overrides.items() if v is not None}
        return replace(base, **clean)  # type: ignore[arg-type]

    # Layout of the data directory --------------------------------------------------

    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing"

    @property
    def ground_truth_dir(self) -> Path:
        return self.data_dir / "ground_truth"

    @property
    def lake_dir(self) -> Path:
        return self.data_dir / "lake"

    @property
    def checkpoint_dir(self) -> Path:
        return self.data_dir / "checkpoints"

    @property
    def warehouse_path(self) -> Path:
        return self.data_dir / "warehouse" / "rastro.duckdb"

    @property
    def reports_dir(self) -> Path:
        return Path("reports")

    def table(self, layer: str, name: str) -> str:
        """Absolute path of a lake table, e.g. ``table("silver", "pix_transactions")``."""
        return str((self.lake_dir / layer / name).resolve())
