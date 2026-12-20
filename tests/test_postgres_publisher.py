import pytest

from dags.postgres_publisher import validate_real_source


def test_accepts_only_canonical_real_lakehouse_paths(tmp_path):
    data_root = tmp_path / "marketpulse"
    silver = data_root / "lakehouse" / "silver" / "market_bars"
    gold = data_root / "lakehouse" / "gold"

    validate_real_source(data_root, silver, gold, "real")


@pytest.mark.parametrize(
    ("silver_suffix", "gold_suffix", "provenance"),
    [
        ("lakehouse/silver/market_bars", "demo-abc/test_pipeline0/gold", "real"),
        ("demo-abc/test_pipeline0/market_bars", "lakehouse/gold", "real"),
        ("lakehouse/silver/market_bars", "lakehouse/gold", "synthetic"),
    ],
)
def test_rejects_demo_roots_and_non_real_provenance(
    tmp_path, silver_suffix, gold_suffix, provenance
):
    data_root = tmp_path / "marketpulse"
    silver = data_root.joinpath(*silver_suffix.split("/"))
    gold = data_root.joinpath(*gold_suffix.split("/"))

    with pytest.raises(ValueError, match="canonical real|non-canonical"):
        validate_real_source(data_root, silver, gold, provenance)
