"""Read only the US equity asset list from Alpaca's assets endpoint."""

from pathlib import Path

from alpaca.trading.client import TradingClient
from alpaca.trading.enums import AssetClass
from alpaca.trading.requests import GetAssetsRequest

from config.alpaca import AlpacaSettings
from contracts.instrument import Instrument

from .checkpoint import now
from .retry import PacedSession, RequestFailure
from .storage import save_json, writer_lock


def snapshot(symbols: tuple[str, ...], settings: AlpacaSettings, session: PacedSession,
             path: Path) -> dict:
    """Fetch one paper assets snapshot and report missing/inactive symbols explicitly."""
    if path.suffix.lower() != ".json":
        raise ValueError("Le référentiel doit être un fichier .json")
    client = TradingClient(settings.api_key, settings.secret_key, paper=True, raw_data=True)
    client._session = session
    with writer_lock(path.parent):
        assets = client.get_all_assets(GetAssetsRequest(asset_class=AssetClass.US_EQUITY))
        if not isinstance(assets, list) or not assets:
            raise RequestFailure(reason="Référentiel vide ou invalide")
        by_symbol = {asset["symbol"]: asset for asset in assets if asset["symbol"] in symbols}
        records = []
        for symbol in symbols:
            if symbol not in by_symbol:
                continue
            asset = by_symbol[symbol]
            status = asset.get("status")
            instrument = Instrument.model_validate({
                "symbol": symbol, "company_name": asset.get("name") or None,
                "sector": asset.get("sector") or None, "exchange": asset.get("exchange") or None,
                "asset_class": asset["class"], "currency": asset.get("currency") or "USD",
                "is_active": {"active": True, "inactive": False}.get(status),
            })
            records.append(instrument.model_dump(mode="json"))
        report = {
            "source": "https://paper-api.alpaca.markets/v2/assets",
            "retrieved_at": now(), "requested": len(symbols), "found": len(records),
            "missing": sorted(set(symbols) - by_symbol.keys()),
            "inactive": [row["symbol"] for row in records if row["is_active"] is False],
            "known_sectors": sum(row["sector"] is not None for row in records),
        }
        save_json(path, {**report, "instruments": records})
        return report
