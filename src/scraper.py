"""Core scraping logic for a single task.

Combines the Wayback CDX client, Playwright browser, and text extractor
into one cohesive workflow:

1. Query CDX API for the snapshot closest to November of the target year.
2. Load the archived page in the browser.
3. Take a full-page screenshot.
4. Extract structured text from the page source.
5. Write screenshot, text JSON, and metadata JSON to disk.
"""

import json
import time
import threading
from pathlib import Path
from datetime import datetime
from typing import Optional

from playwright.sync_api import (
    Error as PlaywrightError,
    TimeoutError as PlaywrightTimeoutError,
)

from .models import Task, TaskResult, slugify
from .browser import BrowserManager, _looks_like_dead_browser
from .wayback import WaybackClient, RateLimitedError, ServiceUnavailableError
from .text_extractor import TextExtractor
from .rate_limiter import RateLimiter
from .network import NetworkMonitor


# ── Shared page-load concurrency guard ────────────────────────────────
# Even if CDX calls are throttled, N workers still fire N Chrome page
# loads at web.archive.org in parallel — each one pulling dozens of
# sub-resources.  Past ~4 concurrent page loads Wayback starts replying
# with ERR_CONNECTION_REFUSED / ERR_CONNECTION_RESET.  Cap the real
# concurrency here so "8 workers" means "8 threads, but at most K of
# them talking to Wayback at once"; the rest wait.
_PAGELOAD_SEMAPHORE = threading.Semaphore(4)


def set_pageload_concurrency(n: int) -> None:
    """Replace the module-level page-load semaphore with a new capacity."""
    global _PAGELOAD_SEMAPHORE
    n = max(1, int(n))
    _PAGELOAD_SEMAPHORE = threading.Semaphore(n)


class SnapshotLookupError(Exception):
    """All retries exhausted due to connection / server errors on the CDX API.

    Distinct from ``None`` (no snapshot found) so the caller can record the
    task as ``failed`` (retriable) rather than ``no_snapshot`` (skipped).
    """


# Chrome network-layer errors — these indicate the SERVER is refusing
# or dropping the connection, NOT that our browser has crashed.
# Treated separately from genuine browser crashes: much longer back-off,
# no pointless browser restart, and aggressive circuit-breaker tripping.
_NET_BLOCK_PATTERNS = (
    "ERR_CONNECTION_REFUSED",
    "ERR_CONNECTION_RESET",
    "ERR_CONNECTION_TIMED_OUT",
    "ERR_CONNECTION_CLOSED",
    "ERR_CONNECTION_ABORTED",
    "ERR_EMPTY_RESPONSE",
    "ERR_SOCKET_NOT_CONNECTED",
    "ERR_TUNNEL_CONNECTION_FAILED",
    "ERR_NAME_NOT_RESOLVED",
    "ERR_NETWORK_CHANGED",
)


def _extract_net_error(msg: str) -> Optional[str]:
    """Return the first ``ERR_*`` code found in *msg*, or ``None``."""
    for p in _NET_BLOCK_PATTERNS:
        if p in msg:
            return p
    return None


class PageScraper:
    """One per worker thread — owns a browser and reuses it across tasks."""

    def __init__(
        self,
        browser: BrowserManager,
        wayback: WaybackClient,
        text_extractor: TextExtractor,
        rate_limiter: RateLimiter,
        network_monitor: NetworkMonitor,
        output_dir: str,
        max_retries: int = 5,
        shutdown_event: Optional[threading.Event] = None,
    ):
        self.browser = browser
        self.wayback = wayback
        self.extractor = text_extractor
        self.rate_limiter = rate_limiter
        self.network = network_monitor
        self.output_dir = Path(output_dir)
        self.max_retries = max_retries
        # Optional event so the orchestrator can break long retry sleeps.
        self._shutdown = shutdown_event or threading.Event()

    def _shutting_down(self) -> bool:
        return self._shutdown.is_set()

    # ── Public entry point ────────────────────────────────────────────

    def scrape(self, task: Task) -> TaskResult:
        result = TaskResult(task=task)

        # 1) Find snapshot
        # SnapshotLookupError  → CDX unreachable, mark as failed (retriable)
        # None                 → CDX reachable but no archive for this URL/year
        try:
            snapshot = self._find_snapshot(task)
        except SnapshotLookupError as exc:
            result.status = "failed"
            result.error = str(exc)
            return result

        if snapshot is None:
            result.status = "no_snapshot"
            return result

        wayback_url, timestamp = snapshot
        result.wayback_url = wayback_url
        result.wayback_timestamp = timestamp

        # 2) Prepare output paths
        task_dir = self._task_dir(task)
        task_dir.mkdir(parents=True, exist_ok=True)
        ss_path = task_dir / "screenshot.png"
        txt_path = task_dir / "text.json"
        meta_path = task_dir / "metadata.json"

        # 3) Capture
        ok = self._capture(wayback_url, ss_path, txt_path, task)

        if ok:
            result.success = True
            result.status = "completed"
            result.screenshot_path = str(ss_path)
            result.text_path = str(txt_path)
            self._write_metadata(meta_path, task, wayback_url, timestamp)
        else:
            result.status = "failed"
            result.error = "Capture failed after retries"

        return result

    # ── Wayback lookup (with retries) ─────────────────────────────────

    def _find_snapshot(self, task: Task) -> Optional[tuple]:
        """
        Return ``(wayback_url, timestamp)`` or ``None`` (no snapshot exists).

        Raises ``SnapshotLookupError`` if the CDX API is unreachable after all
        retries — the caller will mark the task as ``failed`` (retriable)
        rather than ``no_snapshot`` (permanently skipped).

        Fast path: if the orchestrator's discovery phase already populated
        ``task.wayback_url`` / ``task.wayback_timestamp``, return those
        directly without touching CDX.
        """
        # ── Fast path: discovery phase pre-resolved this task ─────────
        if task.wayback_url and task.wayback_timestamp:
            return task.wayback_url, task.wayback_timestamp

        last_err = ""
        for attempt in range(self.max_retries):
            if self._shutting_down():
                raise SnapshotLookupError("Shutdown requested")
            self.network.wait_until_online()
            try:
                self.rate_limiter.wait()
                # Returns (url, ts) on success, None if no snapshot exists
                return self.wayback.find_closest_snapshot(task.url, task.year)

            except RateLimitedError as exc:
                last_err = str(exc)
                print(f"    CDX rate-limited, waiting {exc.retry_after}s...")
                if self._shutdown.wait(timeout=exc.retry_after):
                    raise SnapshotLookupError("Shutdown requested")

            except ServiceUnavailableError:
                self.rate_limiter.record_failure()
                last_err = "CDX 503 Service Unavailable"
                delay = self.rate_limiter.backoff_wait(attempt)
                print(f"    CDX 503, backoff {delay:.1f}s "
                      f"(attempt {attempt + 1}/{self.max_retries})")

            except Exception as exc:
                # Connection errors, timeouts, unexpected HTTP errors
                self.rate_limiter.record_failure()
                last_err = str(exc)[:200]
                if attempt < self.max_retries - 1:
                    delay = self.rate_limiter.backoff_wait(attempt)
                    print(f"    CDX error: {last_err[:80]}, "
                          f"retry {attempt + 2}/{self.max_retries} in {delay:.1f}s")
                else:
                    print(f"    CDX lookup failed after {self.max_retries} "
                          f"attempts: {last_err[:80]}")

        # All retries exhausted due to errors — NOT the same as "no snapshot"
        raise SnapshotLookupError(
            f"CDX API unreachable after {self.max_retries} attempts: {last_err[:120]}"
        )

    # ── Page capture (screenshot + text) ──────────────────────────────

    def _capture(
        self,
        url: str,
        ss_path: Path,
        txt_path: Path,
        task: Task,
    ) -> bool:
        # Track consecutive "browser is dead" attempts — if we restart
        # twice and STILL can't reach chromedriver, something is wrong
        # at the OS level (driver binary missing, port exhaustion,
        # console got Ctrl-C'd, etc.) and burning all 5 retries against
        # a dead local process is pointless.
        dead_driver_strikes = 0

        for attempt in range(self.max_retries):
            if self._shutting_down():
                return False
            self.network.wait_until_online()
            try:
                self.rate_limiter.wait()

                # Make sure the browser is still alive
                if not self.browser.is_alive():
                    try:
                        self.browser.restart()
                    except Exception as exc:
                        dead_driver_strikes += 1
                        if dead_driver_strikes >= 2:
                            print(
                                f"    Browser cannot be restarted "
                                f"({exc}); aborting task."
                            )
                            return False
                        continue

                # Cap real concurrency against web.archive.org.  With
                # 8 workers this is what actually keeps us below the
                # IP-level threshold: at most K threads load a Wayback
                # page at a time, the others wait here.
                with _PAGELOAD_SEMAPHORE:
                    self.browser.load_page(url)
                    self.browser.hide_wayback_toolbar()
                    self.browser.scroll_to_load()
                    self.browser.wait_for_images()

                    # Screenshot
                    self.browser.take_full_screenshot(ss_path)

                    # Grab the HTML before releasing — the browser is
                    # still pointed at the archived page here.
                    html = self.browser.get_page_source()
                text_data = self.extractor.extract(html)
                text_data.update({
                    "task_id": task.task_id,
                    "university": task.university_name,
                    "site_type": task.site_type,
                    "year": task.year,
                    "source_url": url,
                })
                with open(txt_path, "w", encoding="utf-8") as fh:
                    json.dump(text_data, fh, indent=2, ensure_ascii=False)

                self.rate_limiter.record_success()
                return True

            except (PlaywrightError, PlaywrightTimeoutError) as exc:
                err_msg = str(exc)
                net_code = _extract_net_error(err_msg)

                if net_code is not None:
                    # ── Server is blocking us at the TCP level ────────
                    # Browser is fine — don't waste time restarting it.
                    # Record multiple failures so the shared circuit
                    # breaker trips and slows every worker, not just us.
                    for _ in range(4):
                        self.rate_limiter.record_failure()

                    # 30s → 60s → 120s → 240s → 480s (capped at 600s)
                    penalty = min(30 * (2 ** attempt), 600)
                    print(
                        f"    Wayback blocked us [{net_code}] "
                        f"(attempt {attempt + 1}/{self.max_retries}) "
                        f"on {url[:80]}\n"
                        f"    Pausing {penalty}s for the block to clear..."
                    )
                    if attempt < self.max_retries - 1:
                        self.network.wait_until_online()
                        # Interruptible sleep — Ctrl-C breaks out within
                        # 1s instead of forcing the user to wait 8 min.
                        if self._shutdown.wait(timeout=penalty):
                            return False
                elif _looks_like_dead_browser(err_msg):
                    # ── Browser itself is gone ────────────────────────
                    dead_driver_strikes += 1
                    print(
                        f"    Browser dead (strike "
                        f"{dead_driver_strikes}) on {url[:80]}: "
                        f"{err_msg[:120]}"
                    )
                    if dead_driver_strikes >= 2:
                        return False
                    try:
                        self.browser.restart()
                    except Exception:
                        return False
                else:
                    # ── Genuine browser crash / hang ──────────────────
                    self.rate_limiter.record_failure()
                    print(
                        f"    Browser crash (attempt {attempt + 1}/"
                        f"{self.max_retries}) on {url[:80]}: "
                        f"{err_msg[:120]}"
                    )
                    try:
                        self.browser.restart()
                    except Exception:
                        pass
                    if attempt < self.max_retries - 1:
                        self.rate_limiter.backoff_wait(attempt)

            except Exception as exc:
                # Some browser-died errors leak through as plain
                # Exceptions (e.g. greenlet teardown, transport-level
                # disconnections).  Apply the same dead-browser
                # fingerprint so we don't burn retries on a corpse.
                err_msg = str(exc)
                if _looks_like_dead_browser(err_msg):
                    dead_driver_strikes += 1
                    print(
                        f"    Browser dead (strike "
                        f"{dead_driver_strikes}, raw): {err_msg[:120]}"
                    )
                    if dead_driver_strikes >= 2:
                        return False
                    try:
                        self.browser.restart()
                    except Exception:
                        return False
                    continue

                self.rate_limiter.record_failure()
                if attempt < self.max_retries - 1:
                    delay = self.rate_limiter.backoff_wait(attempt)
                    print(
                        f"    Capture error (attempt {attempt + 1}): "
                        f"{exc}, backoff {delay:.1f}s"
                    )

        return False

    # ── Helpers ───────────────────────────────────────────────────────

    def _task_dir(self, task: Task) -> Path:
        return (
            self.output_dir
            / slugify(task.university_name)
            / slugify(task.site_type)
            / str(task.year)
        )

    @staticmethod
    def _write_metadata(
        path: Path, task: Task, wayback_url: str, timestamp: str
    ) -> None:
        payload = {
            "task_id": task.task_id,
            "university": task.university_name,
            "site_type": task.site_type,
            "year": task.year,
            "original_url": task.url,
            "wayback_url": wayback_url,
            "wayback_timestamp": timestamp,
            "scraped_at": datetime.now().isoformat(),
        }
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, ensure_ascii=False)
