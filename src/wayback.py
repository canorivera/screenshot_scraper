"""Wayback Machine CDX API client.

Uses the CDX Server API to find the archived snapshot whose timestamp is
closest to November 1st of a given year — restricted to that same year so
we never accidentally pull a snapshot from a different year.

Two query modes
---------------
* ``find_closest_snapshot(url, year)`` — one call per (url, year), returning
  the single closest snapshot.  Legacy / fallback path.
* ``find_snapshots_in_range(url, start, end)`` — ONE call covering many
  years at once, returning ``{year: (wayback_url, timestamp)}``.  Used by
  the discovery phase to slash CDX-call volume by ~26× for a 2000-2026
  range.  This is the single biggest lever for not getting IP-blocked
  by web.archive.org.
"""

import threading
import requests
from datetime import datetime
from requests.adapters import HTTPAdapter
from typing import Optional, Tuple, Dict, List


# ── Concurrency guard ─────────────────────────────────────────────────
# Limit concurrent CDX requests across ALL worker threads.  Too many
# simultaneous connections to web.archive.org trigger TCP-level throttling
# that manifests as "Max retries exceeded" connection errors.
#
# Tunable at runtime via ``set_cdx_concurrency(n)`` — the orchestrator
# calls this on startup based on the worker count (typically 2–3).
_CDX_SEMAPHORE = threading.Semaphore(2)


def set_cdx_concurrency(n: int) -> None:
    """Replace the module-level CDX semaphore with a new capacity.

    Must be called BEFORE any worker starts issuing CDX requests
    (the orchestrator does this in its banner / setup phase).
    """
    global _CDX_SEMAPHORE
    n = max(1, int(n))
    _CDX_SEMAPHORE = threading.Semaphore(n)


class RateLimitedError(Exception):
    """Raised when the Wayback API returns HTTP 429."""

    def __init__(self, retry_after: int = 30):
        self.retry_after = retry_after
        super().__init__(f"Rate limited — retry after {retry_after}s")


class ServiceUnavailableError(Exception):
    """Raised when the Wayback API returns HTTP 503."""


class WaybackClient:
    """
    Thread-safe CDX API client.

    Each thread gets its own ``requests.Session`` (the library is not
    thread-safe at the session level).

    urllib3's internal retry logic is disabled (``max_retries=0`` on the
    adapter) so that our own retry loop in ``scraper.py`` has full control
    over back-off timing and failure counting.

    Parameters
    ----------
    target_month, target_day : int
        The month/day to target within each year (default: November 1).
    timeout : int
        HTTP timeout for CDX requests in seconds.
    """

    CDX_URL = "https://web.archive.org/cdx/search/cdx"

    def __init__(
        self,
        target_month: int = 11,
        target_day: int = 1,
        timeout: int = 45,
    ):
        self.target_month = target_month
        self.target_day = target_day
        self.timeout = timeout
        self._local = threading.local()

    # ── Session (per-thread) ──────────────────────────────────────────

    def _session(self) -> requests.Session:
        if not hasattr(self._local, "session") or self._local.session is None:
            s = requests.Session()
            s.headers.update(
                {
                    "User-Agent": (
                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) "
                        "Chrome/124.0.0.0 Safari/537.36"
                    )
                }
            )
            # Disable urllib3's own retry loop — our retry logic in
            # scraper.py handles all back-off.  Without this, urllib3
            # silently retries 3× internally and raises MaxRetryError
            # only after those internal attempts, wasting time and
            # confusing our failure counters.
            no_retry = HTTPAdapter(max_retries=0)
            s.mount("https://", no_retry)
            s.mount("http://", no_retry)
            self._local.session = s
        return self._local.session

    # ── Public API ────────────────────────────────────────────────────

    def find_closest_snapshot(
        self, url: str, year: int
    ) -> Optional[Tuple[str, str]]:
        """
        Return ``(wayback_url, timestamp)`` for the snapshot closest to
        November of *year*, or ``None`` if nothing is archived that year.

        Raises
        ------
        RateLimitedError
            HTTP 429 — caller should sleep ``retry_after`` seconds.
        ServiceUnavailableError
            HTTP 503 — transient server-side issue, retry with back-off.
        requests.RequestException
            Any other network / HTTP problem (caller should retry).
        """
        target_ts = f"{year}{self.target_month:02d}{self.target_day:02d}"

        params = {
            "url": url,
            "output": "json",
            "fl": "timestamp,original,statuscode",
            "limit": 1,
            "from": f"{year}0101",
            "to": f"{year}1231",
            "closest": target_ts,
            "sort": "closest",
        }

        # Acquire semaphore BEFORE the HTTP call so at most 2 threads
        # hit the CDX endpoint simultaneously.
        with _CDX_SEMAPHORE:
            resp = self._session().get(
                self.CDX_URL, params=params, timeout=self.timeout
            )

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 30))
            raise RateLimitedError(retry_after)
        if resp.status_code == 503:
            raise ServiceUnavailableError()

        resp.raise_for_status()

        # ── Parse response ────────────────────────────────────────────
        body = resp.text.strip()
        if not body or body == "[]":
            return None

        data = resp.json()
        if len(data) < 2:  # header row only, no actual results
            return None

        timestamp, original_url, statuscode = data[1]

        # Reject captures that are clearly error pages
        if statuscode and statuscode[0] in ("4", "5"):
            return None

        wayback_url = f"https://web.archive.org/web/{timestamp}/{original_url}"
        return wayback_url, timestamp

    # ── Bulk discovery ────────────────────────────────────────────────

    def find_snapshots_in_range(
        self,
        url: str,
        start_year: int,
        end_year: int,
    ) -> Dict[int, Tuple[str, str]]:
        """
        Return ``{year: (wayback_url, timestamp)}`` for every year in
        ``[start_year, end_year]`` that has at least one usable snapshot.

        Years absent from the result dict have NO snapshot in that year
        and should be marked ``no_snapshot`` upfront.

        How
        ---
        Issues ONE CDX call covering the entire year range, with
        ``collapse=timestamp:8`` so we get at most one row per day
        (typical universities have far more captures than we need).
        We then group rows by year and pick the one whose timestamp
        is closest to ``target_month / target_day`` (default Nov 1).

        For a 2000–2026 range this replaces 27 separate CDX calls
        with 1 — the single biggest reduction in our request volume
        against web.archive.org, which is what triggers the IP-level
        ``ERR_CONNECTION_REFUSED`` blocks.

        Raises the same exceptions as ``find_closest_snapshot``.
        """
        if start_year > end_year:
            return {}

        params = {
            "url": url,
            "output": "json",
            "fl": "timestamp,original,statuscode",
            "from": f"{start_year}0101",
            "to": f"{end_year}1231",
            # One row per MONTH — for 27 years that's at most 324 rows
            # vs ~9000 with daily granularity.  We only pick one snapshot
            # per year anyway, so monthly resolution is overkill already.
            # This keeps response sizes small for heavily-archived sites
            # like unam.mx where daily collapse would otherwise time out.
            "collapse": "timestamp:6",
            "limit": 5000,
        }

        # Bulk queries can be slow on the server side — give them more
        # headroom than the per-year queries.
        bulk_timeout = max(self.timeout, 90)
        with _CDX_SEMAPHORE:
            resp = self._session().get(
                self.CDX_URL, params=params, timeout=bulk_timeout
            )

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 30))
            raise RateLimitedError(retry_after)
        if resp.status_code == 503:
            raise ServiceUnavailableError()

        resp.raise_for_status()

        body = resp.text.strip()
        if not body or body == "[]":
            return {}

        data = resp.json()
        if len(data) < 2:
            return {}

        # ── Group rows by year, drop error captures ───────────────────
        per_year: Dict[int, List[Tuple[str, str]]] = {}
        for row in data[1:]:
            try:
                ts, original, sc = row[0], row[1], row[2]
            except (IndexError, TypeError):
                continue
            if sc and sc[:1] in ("4", "5"):
                continue
            try:
                year = int(ts[:4])
            except ValueError:
                continue
            if year < start_year or year > end_year:
                continue
            per_year.setdefault(year, []).append((ts, original))

        # ── Pick closest-to-target snapshot for each year ─────────────
        out: Dict[int, Tuple[str, str]] = {}
        for year, rows in per_year.items():
            try:
                target_dt = datetime(year, self.target_month, self.target_day)
            except ValueError:
                target_dt = datetime(year, 11, 1)

            best = min(
                rows,
                key=lambda r: abs(
                    (_parse_ts(r[0]) - target_dt).total_seconds()
                ),
            )
            ts, original = best
            wayback_url = f"https://web.archive.org/web/{ts}/{original}"
            out[year] = (wayback_url, ts)
        return out


def _parse_ts(ts: str) -> datetime:
    """Parse a Wayback ``YYYYMMDDHHMMSS`` (or shorter) timestamp."""
    ts = (ts + "00000000000000")[:14]   # right-pad short timestamps
    try:
        return datetime.strptime(ts, "%Y%m%d%H%M%S")
    except ValueError:
        # Last-ditch: just the date
        return datetime.strptime(ts[:8], "%Y%m%d")
