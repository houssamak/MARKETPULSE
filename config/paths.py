"""Resolve local and mounted MarketPulse storage paths without creating them."""

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def settings() -> dict[str, str | None]:
    """Give process settings priority over local defaults."""
    values = {**dotenv_values(PROJECT_ROOT / ".env", interpolate=False), **os.environ}
    return {
        name: value for name, value in values.items()
        if name.startswith("MP_") or name == "PYSPARK_PYTHON"
    }


@dataclass(frozen=True)
class LakehousePaths:
    """Paths used by Hiba's ingestion and quality components."""

    raw_history: Path
    bronze_history: Path
    bronze_stream: Path
    market_bars: Path
    instruments: Path
    quarantine: Path
    checkpoints: Path
    replay: Path
    warehouse: Path

    @classmethod
    def from_env(cls) -> "LakehousePaths":
        """Resolve relative overrides from the repository root."""
        env = settings()

        def path(name: str, fallback: Path) -> Path:
            return (PROJECT_ROOT / (env.get(name) or fallback)).resolve()

        data = path("MP_DATA_ROOT", Path("data"))
        lake = path("MP_LAKEHOUSE_ROOT", data / "lakehouse")
        return cls(
            raw_history=path("MP_RAW_HISTORY", data / "raw" / "history"),
            bronze_history=path("MP_BRONZE_HISTORY", lake / "bronze" / "raw_history"),
            bronze_stream=path("MP_BRONZE_STREAM", lake / "bronze" / "raw_stream"),
            market_bars=path("MP_MARKET_BARS", lake / "silver" / "market_bars"),
            instruments=path("MP_INSTRUMENTS", lake / "silver" / "instruments"),
            quarantine=path("MP_QUARANTINE", lake / "quarantine"),
            checkpoints=path("MP_CHECKPOINTS", data / "checkpoints"),
            replay=path("MP_REPLAY", data / "replay"),
            warehouse=path("MP_SPARK_WAREHOUSE", data / "spark-warehouse"),
        )
