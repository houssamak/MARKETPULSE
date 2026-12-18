"""Validate real Alpaca historical minute bars and save a local CSV."""

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
from alpaca.common.exceptions import APIError
from alpaca.data.enums import DataFeed
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.requests import StockBarsRequest
from alpaca.data.timeframe import TimeFrame
from requests.exceptions import RequestException

from config.alpaca import PROJECT_ROOT, SYMBOLS, ConfigurationError, load_settings

REQUIRED_COLUMNS = {"symbol", "timestamp", "open", "high", "low", "close", "volume"}
SAMPLE_PATH = PROJECT_ROOT / "data" / "samples" / "historical_sample.csv"
HTTP_ERRORS = {
    401: "Authentification Alpaca échouée.",
    403: "Permissions insuffisantes pour les données historiques IEX.",
    429: "Limite de requêtes Alpaca atteinte. Réessayez plus tard.",
}


class HistoricalDataError(ValueError):
    """Report a historical response that cannot validate the source."""


def build_request(feed: DataFeed, now: datetime | None = None) -> StockBarsRequest:
    """Select seven whole UTC calendar days ending before the last 24 hours."""
    now = now if now is not None else datetime.now(UTC)
    if now.utcoffset() is None:
        raise ValueError("La référence temporelle doit indiquer un fuseau horaire.")
    cutoff = now.astimezone(UTC) - timedelta(hours=24)
    end_exclusive = cutoff.replace(hour=0, minute=0, second=0, microsecond=0)
    # Alpaca interprets both endpoints as inclusive.
    return StockBarsRequest(
        symbol_or_symbols=list(SYMBOLS),
        timeframe=TimeFrame.Minute,
        feed=feed,
        start=end_exclusive - timedelta(days=7),
        end=end_exclusive - timedelta(seconds=1),
    )


def validate_bars(frame: pd.DataFrame) -> pd.DataFrame:
    """Expose the SDK index as columns and validate the response for all symbols."""
    if frame.empty:
        raise HistoricalDataError("Réponse historique vide pour la période demandée.")

    if isinstance(frame.index, pd.MultiIndex):
        frame = frame.reset_index()
    missing_columns = REQUIRED_COLUMNS.difference(frame.columns)
    if missing_columns:
        raise HistoricalDataError(
            f"Colonnes essentielles absentes ({', '.join(sorted(missing_columns))})."
        )

    frame = frame.assign(
        timestamp=pd.to_datetime(frame["timestamp"], utc=True, errors="coerce", format="ISO8601")
    )
    if frame[list(REQUIRED_COLUMNS)].isna().any().any():
        raise HistoricalDataError("La réponse contient des valeurs essentielles manquantes ou invalides.")
    missing_symbols = set(SYMBOLS).difference(frame["symbol"])
    if missing_symbols:
        raise HistoricalDataError(f"Symboles absents de la réponse ({', '.join(sorted(missing_symbols))}).")
    return frame


def save_sample(frame: pd.DataFrame, path: Path = SAMPLE_PATH) -> None:
    """Write the validated dataset with its original optional fields."""
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(path, index=False)


def print_summary(frame: pd.DataFrame) -> None:
    """Display a preview, observation counts and the UTC timestamp range."""
    print(frame.head(5).to_string(index=False))
    print(f"Nombre total de lignes : {len(frame)}")
    print("Lignes par symbole")
    print(frame.groupby("symbol").size().to_string())
    print(f"Premier horodatage UTC : {frame['timestamp'].min().isoformat()}")
    print(f"Dernier horodatage UTC : {frame['timestamp'].max().isoformat()}")


def main() -> int:
    """Fetch, validate and export a real Alpaca sample."""
    try:
        settings = load_settings()
        client = StockHistoricalDataClient(settings.api_key, settings.secret_key)
        request = build_request(settings.feed)
        print(f"Requête IEX en UTC du {request.start} au {request.end}", flush=True)
        frame = validate_bars(client.get_stock_bars(request).df)
        save_sample(frame)
    except (ConfigurationError, HistoricalDataError) as exc:
        print(exc, file=sys.stderr)
    except APIError as exc:
        status = exc.status_code
        print(HTTP_ERRORS.get(status, f"Erreur de l’API historique Alpaca (HTTP {status})."), file=sys.stderr)
    except RequestException as exc:
        print(f"Erreur réseau ou HTTP vers Alpaca ({type(exc).__name__}).", file=sys.stderr)
    except OSError:
        print("Impossible de lire la configuration ou d’écrire le fichier CSV.", file=sys.stderr)
    except (ValueError, KeyError, TypeError, AttributeError):
        print("La réponse historique Alpaca présente un format inattendu.", file=sys.stderr)
    else:
        print_summary(frame)
        print(f"CSV enregistré dans {SAMPLE_PATH}")
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
