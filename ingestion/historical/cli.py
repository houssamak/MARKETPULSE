"""Plan, perform and inspect local historical IEX collections."""

import argparse
import json
import logging
import math
from contextlib import ExitStack
from datetime import date
from pathlib import Path

from ruamel.yaml.error import YAMLError

from config.alpaca import ConfigurationError, load_settings
from config.paths import PROJECT_ROOT, LakehousePaths, settings

from .batching import normalize_symbols, read_universe
from .checkpoint import Checkpoints, resolve_plan
from .client import HistoricalClient
from .collector import collect
from .instruments import snapshot
from .retry import PacedSession, RequestFailure
from .storage import writer_lock

LOG = logging.getLogger(__name__)


def parser() -> argparse.ArgumentParser:
    """Build CLI arguments using the same defaults for every invocation."""
    env = settings()
    cli = argparse.ArgumentParser(description="Collecteur historique Alpaca IEX")
    commands = cli.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="État du dernier plan exécuté")
    bars = commands.add_parser("collect", help="Collecter des bougies IEX à la minute")
    assets = commands.add_parser("instruments", help="Extraire le référentiel Alpaca")
    for command in (bars, assets):
        source = command.add_mutually_exclusive_group(required=True)
        source.add_argument("--symbols", nargs="+")
        source.add_argument("--universe", type=Path)
        command.add_argument("--max-retries", type=int, help="Relances par page après le premier essai",
                             default=env.get("MP_HISTORICAL_MAX_RETRIES") or "3")
        command.add_argument("--request-interval", type=float, help="Délai minimal en secondes",
                             default=env.get("MP_HISTORICAL_REQUEST_INTERVAL") or "0.4")
    bars.add_argument("--start", type=date.fromisoformat, help="Date UTC incluse")
    bars.add_argument("--end", type=date.fromisoformat, help="Date UTC exclue")
    bars.add_argument("--years", type=int, help="Années calendaires, dates figées à la première exécution")
    bars.add_argument("--batch-size", type=int, default=env.get("MP_HISTORICAL_BATCH_SIZE") or "5")
    bars.add_argument("--window-days", type=int, default=env.get("MP_HISTORICAL_WINDOW_DAYS") or "7")
    bars.add_argument("--resume", action="store_true", help="Réutiliser la période enregistrée")
    bars.add_argument("--dry-run", action="store_true", help="Estimer hors ligne sans écriture")
    assets.add_argument("--output", type=Path, default=env.get("MP_HISTORICAL_INSTRUMENTS_PATH") or None)
    return cli


def run(args: argparse.Namespace) -> dict:
    """Keep planning and status independent of credentials and network access."""
    paths = LakehousePaths.from_env()
    checkpoint = settings().get("MP_HISTORICAL_CHECKPOINT_PATH")
    root = (PROJECT_ROOT / checkpoint).resolve() if checkpoint else paths.checkpoints / "historical"
    store = Checkpoints(root, paths.raw_history)
    if args.command == "status":
        return store.status()
    symbols = read_universe(args.universe) if args.universe else normalize_symbols(args.symbols)
    if args.max_retries < 0 or args.request_interval < 0 or not math.isfinite(args.request_interval):
        raise ConfigurationError("Délai ou nombre de relances invalide")
    with ExitStack() as stack:
        if args.command == "collect":
            if not args.dry_run:
                for directory in sorted({root, paths.raw_history}):
                    stack.enter_context(writer_lock(directory))
            try:
                plan = resolve_plan(root, symbols, args.start, args.end, args.years,
                                    args.batch_size, args.window_days, args.resume, args.dry_run)
            except ValueError as exc:
                raise ConfigurationError(str(exc)) from None
            if args.dry_run:
                return plan.estimate(args.request_interval)
        auth = load_settings()
        session = stack.enter_context(PacedSession(args.max_retries, args.request_interval))
        if args.command == "instruments":
            target = args.output or paths.raw_history / "_instruments.json"
            return snapshot(symbols, auth, session, target)
        return collect(plan, HistoricalClient(auth, session), store, session)


def main(argv: list[str] | None = None) -> int:
    """Output machine-readable JSON and reserve stderr for diagnostics."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parser().parse_args(argv)
    try:
        report = run(args)
    except (RequestFailure, ConfigurationError) as exc:
        LOG.error("%s", exc)
        return 1
    except (ValueError, OSError, KeyError, TypeError, RuntimeError, YAMLError) as exc:
        LOG.error("Vérifier paramètres, fichiers et verrou de collecte (%s)", type(exc).__name__)
        return 1
    except KeyboardInterrupt:
        LOG.warning("Interruption, reprise possible avec --resume")
        return 130
    print(json.dumps(report, ensure_ascii=False, indent=2))
    if report.get("failed") or report.get("pending") or report.get("missing"):
        return 1
    return int(any(state != "COMPLETED" for state in report.get("states", {})))


if __name__ == "__main__":
    raise SystemExit(main())
