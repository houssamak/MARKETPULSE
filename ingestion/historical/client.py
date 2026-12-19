"""Read-only Alpaca SDK access. The SDK follows next_page_token itself."""

from datetime import timedelta

from alpaca.data.enums import Adjustment, DataFeed
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.requests import StockBarsRequest
from alpaca.data.timeframe import TimeFrame

from config.alpaca import AlpacaSettings

from .batching import Batch
from .retry import PacedSession, RequestFailure


def build_request(batch: Batch) -> StockBarsRequest:
    """Map [start, end) to Alpaca's inclusive end for minute-aligned bars."""
    return StockBarsRequest(
        symbol_or_symbols=list(batch.symbols),
        start=batch.start,
        end=batch.end - timedelta(seconds=1),
        timeframe=TimeFrame.Minute,
        feed=DataFeed.IEX,
        adjustment=Adjustment.RAW,
    )


class HistoricalClient(StockHistoricalDataClient):
    """Validate page structure before the SDK aggregates raw symbol dictionaries."""

    def __init__(self, settings: AlpacaSettings, session: PacedSession) -> None:
        super().__init__(settings.api_key, settings.secret_key, raw_data=True)
        # alpaca-py 0.45 has no public Session injection point.
        self._session = session
        self._tokens: set[str] = set()

    def get(self, path: str, data=None, **kwargs) -> dict:
        """Reject malformed pages and repeated cursors rather than accepting partial data."""
        page = super().get(path, data, **kwargs)
        if not isinstance(page, dict) or not isinstance(page.get("bars"), dict):
            raise RequestFailure(reason="Page Alpaca invalide")
        if not all(isinstance(rows, list) for rows in page["bars"].values()):
            raise RequestFailure(reason="Groupe de bougies invalide")
        token = page.get("next_page_token")
        if token is not None:
            if not isinstance(token, str) or not token or token in self._tokens:
                raise RequestFailure(reason="Curseur Alpaca invalide ou répété")
            self._tokens.add(token)
        return page

    def fetch(self, batch: Batch) -> dict[str, list]:
        """Fetch the entire batch without setting a total row limit."""
        self._tokens.clear()
        bars = self.get_stock_bars(build_request(batch))
        if set(bars).difference(batch.symbols):
            raise RequestFailure(reason="Symbole inattendu dans la réponse")
        return bars
