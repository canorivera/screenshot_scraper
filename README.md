# Wayback Machine University Website Scraper

Captures **a screenshot + structured text snapshot** of every Mexican
university website (and, optionally, every program page) for every year
in a configurable range — pulled from the **Internet Archive's Wayback
Machine** as close to **November 1st** of each year as possible.

Designed to run for hours or days against a flaky home connection,
recover from crashes, and survive Wayback's IP-level rate-limiting.

---

## Pipeline at a glance

```
┌──────────────────────┐    ┌─────────────────────┐    ┌─────────────────────┐
│  universities.json   │───▶│  Phase 1 DISCOVERY  │───▶│  Phase 2 CAPTURE    │
│  (name, main_url,    │    │  one CDX call per   │    │  per (URL, year)    │
│   programs[])        │    │  URL → year-map     │    │  load + screenshot  │
└──────────────────────┘    │  cached in SQLite   │    │  + extract text     │
                            └─────────────────────┘    └─────────────────────┘
                                      │                          │
                                      ▼                          ▼
                            url_snapshots table          output/<uni>/<type>/<year>/
                            url_discovery table              ├─ screenshot.png
                                                             ├─ text.json
                                                             └─ metadata.json
```

The two phases are deliberately separated. **Discovery** is cheap (one
CDX call per URL, covers ~27 years at once) and produces the ground
truth of which years actually have a snapshot. **Capture** is expensive
(loads the full archived page in headless Chrome, scrolls, screenshots,
extracts text) but only runs against years that exist.

---

## Setup

```powershell
# 1) Create + activate venv (Python 3.12+)
python -m venv venv
venv\Scripts\Activate.ps1

# 2) Install Python deps
pip install -r requirements.txt

# 3) One-time: download the Chromium build Playwright will drive
python -m playwright install chromium
```

The third step downloads ~150 MB of browser binaries to a per-user
cache directory (`%LOCALAPPDATA%\ms-playwright` on Windows). On a
corporate machine where antivirus is aggressive, this directory
sometimes gets quarantined — if `playwright install chromium` finishes
but the smoke test below fails, ask IT to whitelist that folder.

Smoke test the install:

```powershell
python -c "from playwright.sync_api import sync_playwright; p = sync_playwright().start(); b = p.chromium.launch(); print('Playwright OK,', b.version); b.close(); p.stop()"
```

You should see `Playwright OK, <chromium-version>` and the prompt
returns within ~5 seconds.

---

## Why two phases? — the optimisation that solved the IP-block problem

The naive approach — and the original design — was *one CDX call per
(URL, year)*. For a config of ~150 URLs across 27 years, that's
**4 050 CDX calls**, half of which return "no snapshot for this year"
*after* a slow round trip. Wayback's per-IP throttle starts dropping
TCP connections at ~5 sustained req/s, which is easy to hit with 8
workers and produces the symptom you see in `requirements.txt`'s sister
project:

```
HTTPSConnectionPool(host='web.archive.org', port=443):
  Max retries exceeded …
Wayback blocked us [ERR_CONNECTION_REFUSED] (attempt 2/5)
[RateLimiter] Circuit OPEN — 15 failures in 60.0s.
```

**With bulk discovery, those 4 050 calls collapse into ~150** — one per
URL, querying CDX with `from=20000101&to=20261231&collapse=timestamp:6`
to get one row per archived month. We then group those rows by year
locally and pick the one closest to Nov 1. **~26× fewer CDX calls
means ~26× less surface area for IP blocking.**

The Phase 2 capture loop is also rate-limited and concurrency-capped —
see [Capture-side throttling](#capture-side-throttling) below.

---

## Repository layout

```
screenshot_scraper/
├── main.py                  # CLI entry point: discover | scrape | status | export
├── requirements.txt
├── universities.json        # Default config (name, main_url, programs[])
├── universities_main_urls_TEST.json   # Tiny config for end-to-end tests
└── src/
    ├── models.py            # Task / TaskResult / University / Program + slugify
    ├── network.py           # NetworkMonitor (TCP probe to 8.8.8.8, pause/resume)
    ├── rate_limiter.py      # Adaptive limiter + circuit breaker (shared by all workers)
    ├── checkpoint.py        # SQLite-backed progress + snapshot cache
    ├── wayback.py           # CDX API client (single-year + bulk-range)
    ├── text_extractor.py    # BeautifulSoup → structured JSON
    ├── browser.py           # Playwright wrapper with crash recovery
    ├── scraper.py           # PageScraper: combines everything for one task
    └── orchestrator.py      # ThreadPoolExecutor + signal handling + phases
```

### Module responsibilities

| Module | Responsibility | Key types |
|---|---|---|
| `models.py` | Plain dataclasses; deterministic ID + slug generation. | `University`, `Program`, `Task`, `TaskResult`, `slugify`, `generate_task_id` |
| `network.py` | Daemon thread that probes connectivity every 15 s. Workers call `wait_until_online()` before every request and block transparently while the link is down. | `NetworkMonitor` |
| `rate_limiter.py` | Pre-request sleep with jitter, exponential back-off, and a circuit breaker that trips after `failure_threshold` failures in `failure_window` seconds. **Shared across every worker** so failures from one thread slow everyone down. | `RateLimiter` |
| `checkpoint.py` | SQLite + WAL. Stores `tasks` (one per (url, year) capture attempt) and the discovery cache (`url_snapshots`, `url_discovery`). | `CheckpointDB` |
| `wayback.py` | CDX HTTP client. `find_closest_snapshot(url, year)` for the legacy per-year path, `find_snapshots_in_range(url, start, end)` for bulk discovery. Module-level semaphore caps concurrent CDX calls across all threads. | `WaybackClient`, `set_cdx_concurrency` |
| `text_extractor.py` | Parses page HTML with BeautifulSoup, strips Wayback toolbar/scripts, walks the DOM into a JSON tree that preserves where each text node lived (`{"tag": "h1", "text": "..."}`, container nodes have `children`). Also flattens an all-links list with `_unwrap_wayback_href` to recover originals. | `TextExtractor` |
| `browser.py` | Headless Chromium via Playwright (sync API). `is_alive`/`restart` for crash recovery, `take_full_screenshot` uses Playwright's native `full_page=True` (no viewport-resize hack, no 16 384 px cap), `hide_wayback_toolbar` removes the archive banner before screenshotting. Each worker thread owns its own `Playwright` + `Browser` + `Context` + `Page` stack — that's the only thread-safety contract Playwright's sync API enforces. | `BrowserManager`, `cleanup_all_browsers` |
| `scraper.py` | One `PageScraper` per worker thread, owning a persistent browser. `scrape(task)`: resolve snapshot (from `task` if pre-resolved, else CDX) → load page → screenshot → extract → write to disk. Two semaphores cap real concurrency: one for CDX calls (`set_cdx_concurrency`), one for Wayback page loads (`set_pageload_concurrency`). | `PageScraper`, `SnapshotLookupError`, `_NET_BLOCK_PATTERNS`, `_DEAD_BROWSER_HINTS` |
| `orchestrator.py` | `ThreadPoolExecutor` driving every `Task`. Handles SIGINT, scales rate-limiter and concurrency caps to `num_workers`, staggers worker start-up to avoid a thundering herd, runs Phase 1 discovery, then Phase 2 captures. | `Orchestrator` |

---

## Output layout

```
output/
├── checkpoint.db                              # SQLite progress tracker
└── <university-slug>/
    └── <site-type-slug>/
        └── <year>/
            ├── screenshot.png                 # Full-page PNG
            ├── text.json                      # Structured DOM extract
            └── metadata.json                  # task_id, original URL, wayback URL, ts, scraped_at
```

`<site-type-slug>` is `"main"` for the university's main page and a
slug of the program name for program-specific captures (e.g.
`licenciatura-en-economia`).

`task_id`s are deterministic: `{uni-slug}__{type-slug}__{year}`. Slugs
are generated by NFKD-normalising Unicode → stripping accents → ASCII;
slugs longer than 80 chars are truncated and have a 6-char SHA-256
suffix appended for uniqueness.

### `text.json` schema

```json
{
  "page_title":        "Universidad …",
  "meta_description":  "…",
  "full_text":         "…flat dump of all visible text…",
  "structure":         [   // recursive DOM tree, container nodes have children
    {"tag": "header", "children": [
      {"tag": "h1", "text": "Bienvenido"},
      {"tag": "nav", "children": [
        {"tag": "a", "text": "Inicio", "href": "http://…"}
      ]}
    ]},
    …
  ],
  "links": [               // flat list of every <a href>
    {"text": "Admisiones", "href": "http://…"},
    …
  ],
  "task_id":     "uni-slug__main__2018",
  "university": "…",
  "site_type":  "main",
  "year":       2018,
  "source_url": "https://web.archive.org/web/…/http://…"
}
```

---

## CLI

```text
python main.py <command> [options]
```

| Command | Purpose |
|---|---|
| `discover` | Phase 1 only. Bulk-query CDX so you know which (URL, year) pairs are worth capturing. |
| `scrape`   | Auto-runs discovery for any URL not yet cached, then runs Phase 2 captures. |
| `status`   | Print counts of `completed` / `no_snapshot` / `failed` from the checkpoint DB. |
| `export`   | Dump every checkpoint row to a JSON file. |

### Common options

```
--config FILE        Universities JSON  (default: universities.json)
--output DIR  -o     Output directory   (default: output)
--start-year N       Inclusive          (default: 2000)
--end-year   N       Inclusive          (default: 2026)
--main-only          Skip program URLs
--universities NAME  Substring filter (multiple values OK)
--patient            Longer delays — use on flaky / slow connections
--retries N          Max attempts per task (default: 5)
```

### `scrape`-only options

```
--workers N  -w           Parallel browser workers (default: 4)
--retry-no-snapshot       Re-test URLs that previously had no snapshot
--skip-discovery          Don't run Phase 1; trust whatever's already cached
--page-timeout N          Playwright page-load timeout, seconds (default: 60)
--image-wait N            Max seconds to wait for <img> to load (default: 8)
```

### Recommended workflow for large runs

```powershell
# 1) Cache the year-maps for every URL (cheap, ~150 CDX calls).
python main.py discover --config universities.json -o output

# 2) Run captures.  Discovery cache is honoured automatically;
#    only years that actually exist on Wayback get queued.
python main.py scrape --config universities.json -o output -w 8 --patient

# 3) Resumes are free — just run #2 again after a crash, network
#    drop, or Ctrl-C.  Already-completed and known-no-snapshot tasks
#    are skipped.
```

---

## Resilience

### Resume after crash, Ctrl-C, or power loss

Every task outcome is committed to `checkpoint.db` (SQLite WAL) the
moment it returns. Restarting `main.py scrape …` always re-checks the
DB and skips anything in `completed` / `no_snapshot`. `failed` tasks
are re-queued automatically.

### Network-down handling

`NetworkMonitor` daemon thread probes `8.8.8.8:53` every 15 s. When
the link drops, every worker blocks at the next `wait_until_online()`
call and the run pauses cleanly. When connectivity returns, all
workers resume in place.

### Capture-side throttling

Three layers of throttle keep us under Wayback's per-IP limits:

1. **CDX semaphore** (`_CDX_SEMAPHORE`) — at most ~`num_workers // 4`
   threads make a CDX call at once.
2. **Page-load semaphore** (`_PAGELOAD_SEMAPHORE`) — at most
   `min(num_workers, 4)` threads are pulling an archived page from
   `web.archive.org` at once. This is the main lever for 8-worker runs
   because each page load fetches dozens of sub-resources.
3. **Adaptive `RateLimiter`** — base inter-request sleep + jitter,
   scaled with worker count. A circuit-breaker trips after
   `failure_threshold` failures in `failure_window` seconds and adds
   `circuit_pause` to every request until the failure rate drops.

When Chrome reports `ERR_CONNECTION_REFUSED` / `ERR_CONNECTION_RESET`
(IP-level block), the scraper:

* records 4 failures so the shared circuit breaker trips fast,
* sleeps `30 → 60 → 120 → 240 → 480 s` between retries (capped at 600),
* does **not** restart the browser (it's healthy — the *server* is
  blocking us),
* exits the long sleep early on Ctrl-C.

### Browser-died handling

If the Chromium process or its CDP socket dies mid-task, the capture
loop fingerprints the resulting `playwright.sync_api.Error` via
`_DEAD_BROWSER_HINTS` (`"Target page, context or browser has been
closed"`, `"Connection terminated"`, etc.) and bails out after two
restart attempts. This avoids burning all 5 retries against a corpse.

The entire family of *"Can not connect to the Service …
chromedriver.exe"* errors that plagued the previous Selenium build
is gone — Playwright bundles its own browser binaries and talks to
them over a local CDP socket it manages itself, so there is no
separate driver process for the OS or antivirus to interfere with.

### Graceful shutdown

The `_shutdown` event is shared between the orchestrator and every
`PageScraper`. `wait(timeout=…)` is used instead of `time.sleep` for
all long penalty sleeps, so Ctrl-C unblocks within a second even if a
worker is mid-`Pausing 480s`. The `ThreadPoolExecutor` then drains all
in-flight workers, after which `cleanup_all_browsers()` calls
`driver.quit()` on every registered driver.

---

## Configuration JSON

```json
[
  {
    "name": "UNIVERSIDAD DEL VALLE DE MÉXICO - CAMPUS UNO HERMOSILLO",
    "estado": "SONORA",
    "main_url": "https://uvm.mx/",
    "programs": [
      {"name": "Licenciatura en Derecho", "url": "https://uvm.mx/derecho"}
    ]
  }
]
```

The `estado` field is ignored by the scraper but kept for downstream
analysis. Programs are optional — pass `--main-only` to skip them
entirely even when present.

---

## Tuning for your machine / network

| Knob | Default | When to raise / lower |
|---|---|---|
| `--workers` | 4 | Each Chrome ≈ 300 MB RAM. 8 workers ≈ 2.4 GB. Beyond 8 you start thrashing your CPU and Wayback's IP throttle simultaneously. |
| `--patient` | off | Turn on for poor connections. Doubles base delay, trebles the 503 back-off, and gives `page_load_timeout` 120 s instead of 60. |
| `--retries` | 5 | 5 is enough — beyond that you're hitting permanent failures, not transient ones. |
| `--page-timeout` | 60 s | Some heavily-archived sites (e.g. unam.mx in 2010) take >30 s to render. Raise if you see frequent timeouts. |
| `--image-wait` | 8 s | Cap on lazy-load wait. Setting it higher rarely helps; many `<img>` never report `complete` for ad/tracker URLs. |

---

## Diagnostics

```powershell
python main.py status -o output     # Shows per-status counts from the checkpoint
python main.py export -o output -f run_export.json
```

To inspect the discovery cache directly:

```powershell
sqlite3 output\checkpoint.db `
  "SELECT url, COUNT(*) FILTER (WHERE has_snapshot=1) AS yrs_with FROM url_snapshots GROUP BY url"
```

---

## Known limits

* **One snapshot per year.** By design — we want a longitudinal
  series, not every capture. The closest-to-Nov-1 snapshot wins.
* **No JavaScript-rendered content beyond what Wayback froze.**
  We render whatever Wayback served, which already includes the
  archived JS execution. SPA sites that fetch fresh JSON at runtime
  will look broken (Wayback can't replay those XHRs reliably).
* **Screenshots are capped at 16 384 px tall** (Chrome texture limit).
  Pages longer than that are truncated.
* **`collapse=timestamp:6` in bulk discovery** means we ignore
  intra-month variations. We pick *the row whose timestamp is closest
  to YYYY-11-01* among monthly representatives — for our use case
  (one capture per year, near November) the granularity loss is
  invisible.
