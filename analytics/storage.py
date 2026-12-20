"""Chemins locaux ou montés et opérations Delta de la couche analytique."""

import json
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from config.paths import LakehousePaths, PROJECT_ROOT, settings


@dataclass(frozen=True)
class Storage:
    silver: Path
    root: Path

    def __post_init__(self) -> None:
        if self.root.is_relative_to(self.silver) or self.silver.is_relative_to(self.root):
            raise ValueError("Séparer les répertoires Silver et Gold")

    @classmethod
    def from_env(cls) -> "Storage":
        paths = LakehousePaths.from_env()
        default = paths.market_bars.parent.parent / "gold"
        root = (PROJECT_ROOT / (settings().get("MP_GOLD_ROOT") or default)).resolve()
        for protected in (paths.bronze_history, paths.bronze_stream, paths.instruments,
                          paths.raw_history, paths.quarantine, paths.checkpoints):
            if root.is_relative_to(protected) or protected.is_relative_to(root):
                raise ValueError("Sortie Gold en conflit avec les chemins amont")
        return cls(paths.market_bars, root)

    def uri(self, name: str) -> str:
        return (self.root / name).as_uri()

    def read(self, spark: SparkSession, name: str) -> DataFrame:
        return spark.read.format("delta").load(self.uri(name))

    def replace(self, frame: DataFrame, name: str) -> None:
        frame.write.format("delta").mode("overwrite").save(self.uri(name))

    def publish(self, name: str, metadata: dict) -> None:
        """Publier le pointeur après succès, avec un seul écrivain par racine."""
        path = self.root / name
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
        temp.replace(path)

    def metadata(self, name: str) -> dict:
        return json.loads((self.root / name).read_text(encoding="utf-8"))
