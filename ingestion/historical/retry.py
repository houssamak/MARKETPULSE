"""One rate limiter and retry budget per HTTP page, including SDK pagination."""

import logging
import math
import random
import time
from email.utils import parsedate_to_datetime

import requests

LOG = logging.getLogger(__name__)
TRANSIENT = {429, 500, 502, 503, 504}


class RequestFailure(RuntimeError):
    """Safe diagnostic without URL, request headers or response body."""

    def __init__(self, status: int | None = None, reason: str = "Erreur réseau") -> None:
        self.status = status
        super().__init__(f"HTTP {status}" if status else reason)


def retry_after(header: str | None) -> float:
    """Interpret either seconds or an HTTP date."""
    if not header:
        return 0
    try:
        seconds = float(header)
        return max(0, seconds) if math.isfinite(seconds) else 0
    except ValueError:
        try:
            return max(0, parsedate_to_datetime(header).timestamp() - time.time())
        except (ValueError, TypeError, OverflowError):
            return 0


class PacedSession(requests.Session):
    """Intercept each Alpaca GET while leaving page traversal to alpaca-py."""

    def __init__(self, max_retries: int = 3, interval: float = 0.4) -> None:
        super().__init__()
        if max_retries < 0 or interval < 0 or not math.isfinite(interval):
            raise ValueError("Paramètres de temporisation invalides")
        self.max_retries = max_retries
        self.interval = interval
        self.next_request = 0.0
        self.calls = 0
        self.retries = 0
        self.rate_limit = None

    def request(self, method: str, url: str, **kwargs) -> requests.Response:
        """Bound timeouts, back off transient failures and fail fast on other errors."""
        if method.upper() != "GET":
            raise RequestFailure(reason="Seules les lectures sont autorisées")
        kwargs["timeout"] = (10, 60)
        kwargs["allow_redirects"] = False
        for attempt in range(self.max_retries + 1):
            delay = self.next_request - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            started = time.monotonic()
            self.next_request = started + self.interval
            self.calls += 1
            wait = 0.0
            try:
                response = super().request(method, url, **kwargs)
            except (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError):
                failure = RequestFailure()
            except requests.RequestException:
                raise RequestFailure(reason="Requête HTTP invalide") from None
            else:
                limit = response.headers.get("X-RateLimit-Limit")
                if limit and limit.isdigit() and int(limit) > 0:
                    self.rate_limit = int(limit)
                    self.next_request = max(self.next_request, started + 60 / self.rate_limit)
                remaining = response.headers.get("X-RateLimit-Remaining")
                reset = response.headers.get("X-RateLimit-Reset")
                if remaining == "0" and reset and reset.isdigit():
                    reset_delay = max(0, int(reset) - time.time())
                    self.next_request = max(self.next_request, time.monotonic() + reset_delay)
                if response.status_code == 200:
                    return response
                failure = RequestFailure(response.status_code)
                wait = retry_after(response.headers.get("Retry-After"))
                response.close()
                if failure.status not in TRANSIENT:
                    raise failure
            pause = max(wait, 2 ** min(attempt, 6) + random.uniform(0, 0.5))
            self.next_request = max(self.next_request, time.monotonic() + pause)
            if attempt == self.max_retries:
                raise failure
            self.retries += 1
            LOG.warning("%s, nouvel essai %d dans au moins %.2f s", failure, attempt + 1, pause)
        raise AssertionError("Unreachable retry state")
