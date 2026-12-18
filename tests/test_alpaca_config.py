"""Exercise local Alpaca configuration without accessing the project's credentials."""

from pathlib import Path

import pytest
from alpaca.data.enums import DataFeed

from config.alpaca import ConfigurationError, load_settings

KEY_NAMES = ("ALPACA_API_KEY", "ALPACA_SECRET_KEY")


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate tests from any credentials already present in the process."""
    for name in (*KEY_NAMES, "ALPACA_DATA_FEED"):
        monkeypatch.delenv(name, raising=False)


def test_loads_dotenv_without_showing_secrets(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "ALPACA_API_KEY=fake-id\nALPACA_SECRET_KEY=fake-secret\nALPACA_DATA_FEED=iex\n",
        encoding="utf-8",
    )
    settings = load_settings(env_file)
    assert settings.api_key == "fake-id"
    assert settings.secret_key == "fake-secret"
    assert settings.feed is DataFeed.IEX
    assert "fake-id" not in repr(settings)
    assert "fake-secret" not in repr(settings)


@pytest.mark.parametrize("missing", KEY_NAMES)
def test_reports_missing_or_blank_key(
    missing: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in KEY_NAMES:
        monkeypatch.setenv(name, "fake-value")
    monkeypatch.setenv(missing, "  ")

    with pytest.raises(ConfigurationError, match=missing) as error:
        load_settings(tmp_path / ".env")
    assert "fake-value" not in str(error.value)


def test_uses_environment_and_defaults_to_iex(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in KEY_NAMES:
        monkeypatch.setenv(name, "injected")
    env_file = tmp_path / ".env"
    env_file.write_text("ALPACA_API_KEY=local\n", encoding="utf-8")
    settings = load_settings(env_file)
    assert settings.api_key == "injected"
    assert settings.feed is DataFeed.IEX


def test_rejects_another_feed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in KEY_NAMES:
        monkeypatch.setenv(name, "fake-value")
    monkeypatch.setenv("ALPACA_DATA_FEED", "sip")
    with pytest.raises(ConfigurationError, match="ALPACA_DATA_FEED=iex"):
        load_settings(tmp_path / ".env")
