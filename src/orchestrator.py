"""Orchestrator — coordinates the thread pool, task queue, and progress.

Lifecycle
---------
1. Load the university config and build the full task list.
2. Consult the checkpoint DB to drop already-finished tasks.
3. Spin up a ``ThreadPoolExecutor`` whose workers each own a persistent
   Chrome instance (via thread-local storage).
4. As futures complete, record results in the checkpoint and print
   one-line progress.
5. On ``Ctrl-C``, set a shutdown flag so running workers finish their
   current task and no new tasks start.  All browsers are cleaned up
   in a ``finally`` block.
"""

import json
import os
import time
import random
import threading
import signal
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Optional
from datetime import datetime

from .models import Task, TaskResult, University, Program
from .scraper import PageScraper, set_pageload_concurrency
from .browser import BrowserManager, cleanup_all_browsers
from .wayback import (
    WaybackClient,
    set_cdx_concurrency,
    RateLimitedError,
    ServiceUnavailableError,
)
from .text_extractor import TextExtractor
from .checkpoint import CheckpointDB
from .network import NetworkMonitor
from .rate_limiter import RateLimiter


# Thread-local storage — each pool thread gets its own PageScraper
# (and therefore its own Chrome instance).
_tls = threading.local()


class Orchestrator:

    def __init__(
        self,
        config_file: str,
        output_dir: str,
        num_workers: int = 4,
        max_retries: int = 5,
        patient: bool = False,
        main_only: bool = False,
        start_year: int = 2000,
        end_year: int = 2026,
        page_load_timeout: int = 60,
        image_load_wait: int = 8,
    ):
        self.config_file = config_file
        self.output_dir = output_dir
        self.num_workers = num_workers
        self.max_retries = max_retries
        self.patient = patient
        self.main_only = main_only
        self.start_year = start_year
        self.end_year = end_year
        self.page_load_timeout = page_load_timeout
        self.image_load_wait = image_load_wait

        os.makedirs(output_dir, exist_ok=True)

        # ── Scale global concurrency caps to worker count ─────────────
        # These guard the TWO hotspots where 8 workers in parallel
        # cause IP-level blocking by Wayback:
        #   1. CDX API calls          → cap at ~num_workers // 4, min 2
        #   2. Chrome page loads       → cap at min(num_workers, 4)
        # Past 4 concurrent page loads web.archive.org starts replying
        # with ERR_CONNECTION_REFUSED, so extra workers wait on the
        # semaphore rather than piling on.
        self._cdx_cap = max(2, num_workers // 4)
        self._pageload_cap = min(num_workers, 4)
        set_cdx_concurrency(self._cdx_cap)
        set_pageload_concurrency(self._pageload_cap)

        self.universities = self._load_config()
        self.checkpoint = CheckpointDB(
            os.path.join(output_dir, "checkpoint.db")
        )
        self.network = NetworkMonitor()
        self.rate_limiter = self._make_rate_limiter()

        # Progress counters
        self._lock = threading.Lock()
        self._done = 0
        self._total = 0

        # Graceful shutdown
        self._shutdown = threading.Event()

    # ── Config loading ────────────────────────────────────────────────

    def _load_config(self) -> List[University]:
        with open(self.config_file, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        unis: List[University] = []
        for entry in raw:
            programs = [
                Program(name=p["name"], url=p["url"])
                for p in entry.get("programs", [])
            ]
            unis.append(
                University(
                    name=entry["name"],
                    main_url=entry["main_url"],
                    programs=programs,
                )
            )
        return unis

    def _make_rate_limiter(self) -> RateLimiter:
        # Scale politeness with worker count.  With N workers, the
        # effective request rate is roughly N / base_delay — so to hold
        # a fixed request rate we raise base_delay as N grows.  We also
        # lift the circuit-breaker threshold so transient clusters of
        # failures from 8 workers don't trip it instantly.
        w = self.num_workers
        scale = max(1.0, w / 4.0)           # 4 workers = 1.0x, 8 = 2.0x

        if self.patient:
            return RateLimiter(
                base_delay=8.0 * scale,
                jitter_max=4.0,
                failure_threshold=max(15, w * 2),
                circuit_pause=90.0,
                max_delay=240.0,
            )
        return RateLimiter(
            base_delay=5.0 * scale,
            jitter_max=4.0,
            failure_threshold=max(15, int(w * 1.75)),
            circuit_pause=75.0,
        )

    # ── Task building ─────────────────────────────────────────────────

    def build_tasks(
        self,
        university_names: Optional[List[str]] = None,
        retry_no_snapshot: bool = False,
        skip_discovery: bool = False,
    ) -> List[Task]:
        """
        Generate the pending task list.

        Pipeline:

        1. Filter universities by ``--universities`` flag.
        2. Run the **discovery phase** for every URL we'll touch (cached
           in the checkpoint DB — only URLs not yet discovered hit CDX).
        3. For each (uni, url, year):
             * if discovery says "no snapshot" → write ``no_snapshot``
               directly to the checkpoint and exclude from the task list.
             * if discovery has a snapshot → emit a Task with the
               wayback_url / timestamp **already filled in** so the
               scraper skips its CDX call.
             * if discovery hasn't run for this URL → emit a Task with
               no pre-resolved snapshot; the scraper will fall back to a
               per-task CDX lookup.
        4. Drop tasks already ``completed`` (and ``no_snapshot`` unless
           ``retry_no_snapshot``).
        5. Re-queue ``failed`` tasks automatically.
        """
        unis = self.universities
        if university_names:
            low = [n.lower() for n in university_names]
            unis = [u for u in unis if any(n in u.name.lower() for n in low)]

        # ── Phase 1: gather every URL we care about ───────────────────
        url_pairs: List[tuple] = []   # (university, site_type, url)
        for uni in unis:
            url_pairs.append((uni, "main", uni.main_url))
            if not self.main_only:
                for prog in uni.programs:
                    url_pairs.append((uni, prog.name, prog.url))

        unique_urls = sorted({u for _, _, u in url_pairs})

        # ── Phase 2: discovery (cached, idempotent) ───────────────────
        if not skip_discovery:
            self.discover_snapshots(unique_urls)

        # ── Phase 3: assemble Tasks, pre-resolved where possible ──────
        all_tasks: List[Task] = []
        skipped_no_snapshot = 0
        for uni, site_type, url in url_pairs:
            for year in range(self.start_year, self.end_year + 1):
                cached = self.checkpoint.get_year_snapshot(url, year)
                if cached is None:
                    # URL never discovered — fall back to per-task CDX.
                    all_tasks.append(Task(
                        university_name=uni.name, url=url,
                        site_type=site_type, year=year,
                    ))
                    continue

                wb_url, ts, has_snap = cached
                if has_snap:
                    all_tasks.append(Task(
                        university_name=uni.name, url=url,
                        site_type=site_type, year=year,
                        wayback_url=wb_url, wayback_timestamp=ts,
                    ))
                else:
                    # Discovery confirmed nothing exists → record once,
                    # don't queue a task for it.
                    t = Task(
                        university_name=uni.name, url=url,
                        site_type=site_type, year=year,
                    )
                    if self.checkpoint.get_status(t.task_id) is None:
                        self.checkpoint.mark(
                            task_id=t.task_id,
                            university=uni.name,
                            site_type=site_type,
                            year=year,
                            url=url,
                            status="no_snapshot",
                        )
                    skipped_no_snapshot += 1

        # ── Phase 4: drop already-finished work ───────────────────────
        done_ids = self.checkpoint.get_done_ids(
            include_no_snapshot=not retry_no_snapshot,
        )
        pending = [t for t in all_tasks if t.task_id not in done_ids]

        skipped_done = len(all_tasks) - len(pending)
        print(
            f"Discovery skipped {skipped_no_snapshot} (uni, year) pairs "
            f"with no archive."
        )
        if skipped_done:
            print(
                f"Resuming: {skipped_done} already done, "
                f"{len(pending)} pending."
            )
        else:
            print(f"Total tasks: {len(pending)}")

        return pending

    # ── Discovery phase ───────────────────────────────────────────────

    def discover_snapshots(self, urls: List[str]) -> None:
        """
        For every URL, ensure the (start_year, end_year) range has been
        discovered and cached.  Idempotent: URLs already covered are
        skipped instantly.

        Runs in a small thread pool — we deliberately use FAR fewer
        workers than capture mode (CDX is the rate-limited endpoint
        and one big call per URL is already efficient).
        """
        todo = [
            u for u in urls
            if not self.checkpoint.is_url_discovered(
                u, self.start_year, self.end_year
            )
        ]
        if not todo:
            print(f"Discovery: all {len(urls)} URLs already cached.")
            return

        cached = len(urls) - len(todo)
        print(
            f"Discovery: {cached} URLs already cached, "
            f"{len(todo)} to query (one CDX call each)."
        )

        # Use at most 3 discovery workers — even with 8 capture workers,
        # we don't want to pound CDX during this phase.  CDX semaphore
        # caps actual concurrency too.
        n = min(3, len(todo))
        client = WaybackClient()

        done = 0
        with ThreadPoolExecutor(max_workers=n) as pool:
            futures = {
                pool.submit(self._discover_one, client, u): u for u in todo
            }
            for fut in as_completed(futures):
                if self._shutdown.is_set():
                    for f in futures:
                        f.cancel()
                    break
                url = futures[fut]
                try:
                    n_years = fut.result()
                except Exception as exc:
                    n_years = -1
                    print(f"  Discovery failed for {url[:60]}: {exc}")
                done += 1
                if n_years >= 0:
                    print(
                        f"  [{done}/{len(todo)}] "
                        f"{n_years} year(s) with snapshots :: {url[:80]}"
                    )

    def _discover_one(self, client: WaybackClient, url: str) -> int:
        """Run discovery for one URL with retries + rate limiting."""
        last_err = ""
        for attempt in range(self.max_retries):
            self.network.wait_until_online()
            if self._shutdown.is_set():
                return -1
            try:
                self.rate_limiter.wait()
                snaps = client.find_snapshots_in_range(
                    url, self.start_year, self.end_year
                )
                self.checkpoint.record_url_discovery(
                    url, self.start_year, self.end_year, snaps
                )
                self.rate_limiter.record_success()
                return len(snaps)

            except RateLimitedError as exc:
                last_err = str(exc)
                time.sleep(exc.retry_after)
            except ServiceUnavailableError:
                self.rate_limiter.record_failure()
                last_err = "503"
                self.rate_limiter.backoff_wait(attempt)
            except Exception as exc:
                self.rate_limiter.record_failure()
                last_err = str(exc)[:120]
                if attempt < self.max_retries - 1:
                    self.rate_limiter.backoff_wait(attempt)
        # All retries exhausted — leave URL undiscovered; the scraper
        # will fall back to its own per-task CDX call.
        raise RuntimeError(f"discovery exhausted: {last_err}")

    # ── Execution ─────────────────────────────────────────────────────

    def run(self, tasks: List[Task]) -> List[TaskResult]:
        if not tasks:
            print("Nothing to do — all tasks already complete.")
            return []

        self._total = len(tasks)
        self._done = 0
        results: List[TaskResult] = []

        self._print_banner()
        self.network.start()

        prev_sigint = signal.getsignal(signal.SIGINT)
        signal.signal(signal.SIGINT, self._on_sigint)

        try:
            with ThreadPoolExecutor(max_workers=self.num_workers) as pool:
                futures = {
                    pool.submit(self._worker, task): task for task in tasks
                }
                for future in as_completed(futures):
                    if self._shutdown.is_set():
                        for f in futures:
                            f.cancel()
                        break

                    task = futures[future]
                    try:
                        result = future.result()
                    except Exception as exc:
                        result = TaskResult(
                            task=task,
                            status="failed",
                            error=str(exc)[:200],
                        )

                    results.append(result)
                    self._save(result)
                    self._progress(result)
        finally:
            signal.signal(signal.SIGINT, prev_sigint)
            self.network.stop()
            cleanup_all_browsers()

        self._summary(results)
        return results

    # ── Worker (runs inside a pool thread) ────────────────────────────

    def _worker(self, task: Task) -> TaskResult:
        if self._shutdown.is_set():
            return TaskResult(task=task, status="failed", error="Shutdown")

        scraper = self._thread_scraper()
        self.network.wait_until_online()
        return scraper.scrape(task)

    def _thread_scraper(self) -> PageScraper:
        """Return the PageScraper bound to the current thread.

        On first use by a thread, also applies a staggered startup
        delay — with 8 workers we don't want all 8 Chrome instances
        to launch and hit Wayback in the same 200 ms window, which
        is a classic thundering-herd trigger for IP-level blocks.
        """
        if not hasattr(_tls, "scraper") or _tls.scraper is None:
            # Staggered startup: first worker goes immediately, each
            # subsequent worker waits a randomised 1–3s extra.  This
            # spreads the initial burst of CDX queries and page loads.
            with self._lock:
                self._workers_started = getattr(self, "_workers_started", 0) + 1
                my_index = self._workers_started
            if my_index > 1:
                time.sleep(random.uniform(1.0, 3.0) * min(my_index - 1, 4))

            timeout = self.page_load_timeout
            if self.patient:
                timeout = max(timeout, 120)

            _tls.scraper = PageScraper(
                browser=BrowserManager(
                    page_load_timeout=timeout,
                    image_load_wait=self.image_load_wait,
                ),
                wayback=WaybackClient(),
                text_extractor=TextExtractor(),
                rate_limiter=self.rate_limiter,
                network_monitor=self.network,
                output_dir=self.output_dir,
                max_retries=self.max_retries,
                shutdown_event=self._shutdown,
            )
        return _tls.scraper

    # ── Checkpoint / progress ─────────────────────────────────────────

    def _save(self, r: TaskResult) -> None:
        t = r.task
        self.checkpoint.mark(
            task_id=t.task_id,
            university=t.university_name,
            site_type=t.site_type,
            year=t.year,
            url=t.url,
            status=r.status,
            wayback_url=r.wayback_url,
            wayback_timestamp=r.wayback_timestamp,
            screenshot_path=r.screenshot_path,
            text_path=r.text_path,
            error=r.error,
        )

    def _progress(self, r: TaskResult) -> None:
        with self._lock:
            self._done += 1
            n = self._done

        t = r.task
        if r.status == "completed":
            tag = "OK"
        elif r.status == "no_snapshot":
            tag = "no snapshot"
        else:
            tag = f"FAILED: {r.error or 'unknown'}"

        uni = t.university_name[:50]
        print(f"[{n}/{self._total}] {uni} | {t.site_type} | {t.year} -> {tag}")

    # ── Banner / summary ──────────────────────────────────────────────

    def _print_banner(self) -> None:
        prior = self.checkpoint.count_by_status()
        # Rough upper bound: each Chrome instance averages ~300 MB.
        est_ram_gb = (self.num_workers * 300) / 1024
        print(f"\n{'=' * 62}")
        print(f"  Wayback Scraper  |  {self.num_workers} workers  |  "
              f"retries {self.max_retries}")
        print(f"  Output: {self.output_dir}/")
        print(f"  CDX concurrency: {self._cdx_cap}  |  "
              f"Page-load concurrency: {self._pageload_cap}")
        print(f"  Est. peak RAM: ~{est_ram_gb:.1f} GB for Chrome")
        if prior:
            print(f"  Prior checkpoint: {prior}")
        print(f"  Tasks this run: {self._total}")
        if self.patient:
            print("  Mode: PATIENT (longer delays for slow networks)")
        if self.num_workers >= 8:
            print("  NOTE: 8+ workers — staggered startup active, "
                  "real Wayback concurrency capped by semaphores above.")
        print(f"{'=' * 62}\n")

    @staticmethod
    def _summary(results: List[TaskResult]) -> None:
        counts: dict = {}
        for r in results:
            counts[r.status] = counts.get(r.status, 0) + 1

        print(f"\n{'=' * 62}")
        print("  RUN COMPLETE")
        print(f"{'=' * 62}")
        for status in ("completed", "no_snapshot", "failed"):
            print(f"  {status:>12}: {counts.get(status, 0)}")
        print(f"{'=' * 62}")

    # ── Shutdown ──────────────────────────────────────────────────────

    def _on_sigint(self, _signum, _frame):
        print("\n\nShutdown requested — finishing current tasks...")
        self._shutdown.set()
