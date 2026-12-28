"""Register metadata only; protect existing catalog locations."""

from types import SimpleNamespace

import pytest

from scripts.register_catalog import register, table_locations


class FakeSpark:
    def __init__(self, exists=False, location="file:///different"):
        self.catalog = SimpleNamespace(tableExists=lambda name: exists)
        self.location = location
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)
        return SimpleNamespace(first=lambda: SimpleNamespace(location=self.location))


def test_absent_delta_tables_are_reported_without_creating_data(tmp_path, monkeypatch):
    monkeypatch.setattr("delta.tables.DeltaTable.isDeltaTable", lambda *args: False)
    spark = FakeSpark()
    assert register(spark, {"bronze.raw_stream": tmp_path}) == {
        "registered": [], "unavailable": ["bronze.raw_stream"]}
    assert spark.statements == []


def test_existing_catalog_location_conflict_is_refused(tmp_path, monkeypatch):
    monkeypatch.setattr("delta.tables.DeltaTable.isDeltaTable", lambda *args: True)
    with pytest.raises(ValueError, match="location conflict"):
        register(FakeSpark(exists=True), {"silver.market_bars": tmp_path})


def test_registration_quotes_locations_and_only_creates_external_metadata(tmp_path, monkeypatch):
    monkeypatch.setattr("delta.tables.DeltaTable.isDeltaTable", lambda *args: True)
    spark = FakeSpark()
    path = tmp_path / "market's data"
    report = register(spark, {"gold.daily": path})
    assert report["registered"] == ["gold.daily"]
    assert any("USING DELTA LOCATION" in statement for statement in spark.statements)
    assert not path.exists()
