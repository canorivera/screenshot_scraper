"""Playwright wrapper with crash detection and auto-recovery.

Each worker thread owns exactly one ``BrowserManager``.  All active
instances are registered globally so that ``cleanup_all_browsers()``
can tear them down on shutdown — even if a thread dies without
cleaning up.

Why Playwright (not Selenium)
-----------------------------
* No chromedriver subprocess to spawn, version-match, AV-whitelist, or
  signal-shield.  Playwright bundles its own Chromium and talks to it
  over the CDP socket directly.  This eliminates the entire family of
  ``Can not connect to the Service ... chromedriver.exe`` errors we
  were hitting on the corporate Windows machine.
* Full-page screenshots are a one-liner — no viewport-resize hack,
  no 16 384 px texture-limit ceiling.
* Auto-waiting on every navigation; ``wait_until="networkidle"``
  cleanly handles Wayback's many slow sub-resources.
* Built-in ``page.is_closed()`` / ``browser.is_connected()`` for
  crash detection — no probe trick required.

Threading note
--------------
Playwright's sync API is thread-safe **only** if each thread owns its
own ``Playwright`` instance + ``Browser``.  That matches our existing
pattern (one ``BrowserManager`` per worker via ``threading.local``)
exactly — no other plumbing changes were needed.
"""

import time
import threading
from pathlib import Path
from typing import Optional

from playwright.sync_api import (
    sync_playwright,
    Playwright,
    Browser,
    BrowserContext,
    Page,
    Error as PlaywrightError,
    TimeoutError as PlaywrightTimeoutError,
)


# ── Global browser registry (for shutdown cleanup) ────────────────────

_active_browsers: list["BrowserManager"] = []
_registry_lock = threading.Lock()


def cleanup_all_browsers() -> None:
    """Close every browser that was ever created.  Called on shutdown."""
    with _registry_lock:
        for b in list(_active_browsers):
            b.close()
        _active_browsers.clear()


# ── Patterns that mean "the browser is unrecoverable for this task" ───
# Playwright surfaces these via ``Error.message``.  Treat them as
# "browser dead, restart and move on" rather than burning all retries.
_DEAD_BROWSER_HINTS = (
    "Target page, context or browser has been closed",
    "Browser has been closed",
    "Connection closed",
    "Browser closed",
    "browserType.launch:",          # launch itself failed
    "Executable doesn't exist",     # browser binary missing/AV-quarantined
    "Connection terminated",
)


def _looks_like_dead_browser(msg: str) -> bool:
    """True if *msg* matches the browser-died fingerprint."""
    return any(h in msg for h in _DEAD_BROWSER_HINTS)


# ── User agent (kept identical to the previous Selenium build) ────────
_DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)


# ── BrowserManager ────────────────────────────────────────────────────


class BrowserManager:
    """
    Wraps a headless Chromium instance with:

    * **Crash detection** — ``is_alive()`` checks ``browser.is_connected()``
      and the page handle.
    * **Auto-restart** — ``restart()`` tears down and recreates everything.
    * **Full-page screenshots** with lazy-load scrolling + image-load wait.
    * **Wayback toolbar removal** before capture.
    """

    def __init__(
        self,
        headless: bool = True,
        page_load_timeout: int = 60,
        image_load_wait: int = 8,
        scroll_pause: float = 0.4,
        viewport_width: int = 1920,
        viewport_height: int = 1080,
    ):
        self.headless = headless
        # Playwright timeouts are in milliseconds.
        self.page_load_timeout_ms = page_load_timeout * 1000
        self.image_load_wait = image_load_wait
        self.scroll_pause = scroll_pause
        self.viewport = {"width": viewport_width, "height": viewport_height}

        self._pw: Optional[Playwright] = None
        self._browser: Optional[Browser] = None
        self._context: Optional[BrowserContext] = None
        self._page: Optional[Page] = None

        with _registry_lock:
            _active_browsers.append(self)

    # ── Driver lifecycle ──────────────────────────────────────────────

    def _create_browser(self) -> None:
        """Spin up Playwright + Chromium + a fresh context + page."""
        self._pw = sync_playwright().start()
        # Chromium-args mirror the previous Selenium config so behaviour
        # against quirky archived sites stays comparable.
        self._browser = self._pw.chromium.launch(
            headless=self.headless,
            args=[
                "--no-sandbox",
                "--disable-dev-shm-usage",
                "--disable-gpu",
                "--disable-extensions",
                "--disable-popup-blocking",
            ],
        )
        self._context = self._browser.new_context(
            viewport=self.viewport,
            user_agent=_DEFAULT_UA,
            ignore_https_errors=True,
        )
        # Set both default timeouts on the context so every subsequent
        # navigation / action picks them up automatically.
        self._context.set_default_navigation_timeout(self.page_load_timeout_ms)
        self._context.set_default_timeout(self.page_load_timeout_ms)
        self._page = self._context.new_page()

    @property
    def page(self) -> Page:
        """Lazy-initialised page.  Creates browser+context on first access."""
        if self._page is None or self._page.is_closed():
            self._create_browser()
        return self._page  # type: ignore[return-value]

    def is_alive(self) -> bool:
        """Return ``True`` if the browser is still responsive."""
        if self._browser is None or self._page is None:
            return False
        try:
            if not self._browser.is_connected():
                return False
            if self._page.is_closed():
                return False
            # Cheap round-trip — proves CDP socket is alive.
            _ = self._page.evaluate("1+1")
            return True
        except Exception:
            return False

    def restart(self) -> None:
        """Tear everything down and spin up a fresh stack."""
        self.close()
        self._create_browser()

    def close(self) -> None:
        """Idempotent teardown.  Any of the four handles can already be dead."""
        for closer in (
            lambda: self._page and self._page.close(),
            lambda: self._context and self._context.close(),
            lambda: self._browser and self._browser.close(),
            lambda: self._pw and self._pw.stop(),
        ):
            try:
                closer()
            except Exception:
                pass
        self._page = None
        self._context = None
        self._browser = None
        self._pw = None

    # ── Page loading ──────────────────────────────────────────────────

    def load_page(self, url: str) -> None:
        """
        Navigate to *url* and wait until the network is mostly idle.

        ``wait_until="networkidle"`` waits for ~500 ms of network silence,
        which is the right signal for archived Wayback pages: they pull
        a long tail of tracker / image / font requests, many of which
        time out, and we want them all to settle before we screenshot.

        On timeout we don't raise — partial loads still produce useful
        screenshots.  ``PlaywrightError`` (real failures: target closed,
        connection refused, DNS errors) propagates to the caller.
        """
        try:
            self.page.goto(url, wait_until="networkidle")
        except PlaywrightTimeoutError:
            # Partial load is fine — we've still got the DOM.
            pass

    def hide_wayback_toolbar(self) -> None:
        """Remove the Wayback Machine banner so it doesn't appear in screenshots."""
        try:
            self.page.evaluate("""() => {
                ['wm-ipp-base','wm-ipp','wm-ipp-print','donato','wm-credit']
                    .forEach(id => {
                        const el = document.getElementById(id);
                        if (el) el.style.display = 'none';
                    });
                document.querySelectorAll('[id^="wm-"]')
                    .forEach(el => { el.style.display = 'none'; });
            }""")
        except PlaywrightError:
            pass

    # ── Content preparation ───────────────────────────────────────────

    def scroll_to_load(self) -> None:
        """Scroll the entire page to trigger lazy-loaded images/content."""
        try:
            total_h = self.page.evaluate("document.body.scrollHeight")
            vp = self.page.evaluate("window.innerHeight")
            pos = 0
            while pos < total_h:
                self.page.evaluate(f"window.scrollTo(0, {pos})")
                time.sleep(self.scroll_pause)
                pos += vp
                # Re-measure (page may have grown via lazy-load)
                new_h = self.page.evaluate("document.body.scrollHeight")
                total_h = max(total_h, new_h)
            self.page.evaluate("window.scrollTo(0, 0)")
            time.sleep(0.3)
        except PlaywrightError:
            pass

    def wait_for_images(self) -> None:
        """Poll until all ``<img>`` elements report ``complete``, or timeout."""
        try:
            start = time.time()
            while time.time() - start < self.image_load_wait:
                done = self.page.evaluate("""() => {
                    const imgs = document.querySelectorAll('img');
                    if (imgs.length === 0) return true;
                    for (const img of imgs) {
                        if (!img.complete) return false;
                    }
                    return true;
                }""")
                if done:
                    break
                time.sleep(0.5)
        except PlaywrightError:
            pass

    # ── Screenshot ────────────────────────────────────────────────────

    def take_full_screenshot(self, save_path: Path) -> None:
        """Save a full-page PNG.

        Playwright handles the long-page case natively — no viewport
        resizing, no 16 384 px texture-limit ceiling that we had to
        cap at under Selenium.
        """
        self.page.screenshot(path=str(save_path), full_page=True)

    # ── Page source ───────────────────────────────────────────────────

    def get_page_source(self) -> str:
        return self.page.content()
