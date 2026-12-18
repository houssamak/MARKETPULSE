"""Validate the Alpaca IEX WebSocket and observe real minute bars."""

import argparse
import asyncio
import logging
import math
import sys
from datetime import UTC
from typing import Any

from alpaca.data.live import StockDataStream
from alpaca.data.models import Bar
from websockets.exceptions import InvalidStatus, WebSocketException

from config.alpaca import SYMBOLS, AlpacaSettings, ConfigurationError, load_settings

DEFAULT_DURATION = 120
STREAM_ERRORS = {
    402: "Authentification WebSocket échouée.",
    403: "Permissions WebSocket insuffisantes.",
    405: "Limite de symboles WebSocket atteinte.",
    406: "Limite de connexions WebSocket atteinte.",
    409: "Permissions insuffisantes pour le flux IEX.",
}


class StreamCheckError(RuntimeError):
    """Report a WebSocket failure without relaying raw Alpaca messages."""


class ValidationStream(StockDataStream):
    """Expose the handshake and subscription phases of the pinned SDK."""

    def __init__(self, settings: AlpacaSettings) -> None:
        """Prepare one IEX connection and register the asynchronous bar callback."""
        super().__init__(
            settings.api_key,
            settings.secret_key,
            feed=settings.feed,
            websocket_params={"open_timeout": 10, "close_timeout": 2},
        )
        self.connected = False
        self.authenticated = False
        self.subscribed = False
        self.event_count = 0
        self.subscribe_bars(self.on_bar, *SYMBOLS)

    async def on_bar(self, bar: Bar) -> None:
        """Count and display one real SDK bar in UTC."""
        self.event_count += 1
        timestamp = bar.timestamp.astimezone(UTC).isoformat()
        print(
            f"{bar.symbol} {timestamp} "
            f"open={bar.open} high={bar.high} low={bar.low} "
            f"close={bar.close} volume={bar.volume}",
            flush=True,
        )

    async def _dispatch(self, msg: dict[str, Any]) -> None:
        """Record Alpaca's subscription acknowledgement and delegate market data."""
        if msg.get("T") == "subscription":
            self.subscribed = set(SYMBOLS).issubset(msg.get("bars", []))
            if self.subscribed:
                print(f"Souscription confirmée pour {', '.join(SYMBOLS)}.", flush=True)
            return
        if msg.get("T") == "error":
            raise StreamCheckError(STREAM_ERRORS.get(msg.get("code"), "Alpaca a refusé la souscription."))
        await super()._dispatch(msg)

    async def observe(self) -> None:
        """Use the SDK handshake and receive loop for one connection attempt."""
        await self._connect()
        self.connected = True
        print("Connexion WebSocket établie.", flush=True)
        try:
            await self._auth()
        except ValueError as exc:
            reason = str(exc).lower()
            if "subscription" in reason or "permission" in reason:
                raise StreamCheckError(STREAM_ERRORS[409]) from None
            if "connection limit" in reason:
                raise StreamCheckError(STREAM_ERRORS[406]) from None
            raise StreamCheckError(STREAM_ERRORS[402]) from None
        self.authenticated = True
        print("Authentification réussie.", flush=True)
        await self._send_subscribe_msg()
        await self._consume()


async def run_check(stream: ValidationStream, duration: float) -> int:
    """Observe until the deadline and close the socket even on failure or Ctrl+C."""
    error = None
    try:
        async with asyncio.timeout(duration):
            await stream.observe()
    except TimeoutError:
        if not stream.subscribed:
            error = "Délai dépassé avant confirmation de la souscription."
    except StreamCheckError as exc:
        error = str(exc)
    except InvalidStatus as exc:
        status = exc.response.status_code
        error = {401: STREAM_ERRORS[402], 403: STREAM_ERRORS[403]}.get(
            status, f"Ouverture WebSocket refusée (HTTP {status})."
        )
    except (OSError, WebSocketException) as exc:
        error = f"Erreur réseau ou connexion WebSocket interrompue ({type(exc).__name__})."
    except (ValueError, KeyError, TypeError, IndexError, AttributeError):
        error = "Message Alpaca inattendu pendant la validation WebSocket."
    finally:
        await stream.close()
        print(f"Connexion établie : {'oui' if stream.connected else 'non'}.")
        print(f"Authentification réussie : {'oui' if stream.authenticated else 'non'}.")
        print(f"Souscription confirmée : {'oui' if stream.subscribed else 'non'}.")
        print(f"Nombre de bougies reçues : {stream.event_count}.")

    if error:
        print(error, file=sys.stderr)
        return 1
    if not stream.event_count:
        print("Aucun événement reçu. La réception réelle reste à confirmer pendant une séance active.")
        return 2
    return 0


def main() -> int:
    """Read the observation duration and start the one-shot WebSocket check."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=DEFAULT_DURATION, help="Durée du test en secondes (120 par défaut).")
    args = parser.parse_args()
    if not math.isfinite(args.duration) or args.duration <= 0:
        parser.error("--duration doit être un nombre fini strictement positif.")

    logging.disable(logging.CRITICAL)
    try:
        stream = ValidationStream(load_settings())
        return asyncio.run(run_check(stream, args.duration))
    except ConfigurationError as exc:
        print(exc, file=sys.stderr)
        return 1
    except OSError:
        print("Impossible de lire la configuration ou de fermer la connexion WebSocket.", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Test WebSocket interrompu.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
