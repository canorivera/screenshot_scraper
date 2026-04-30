"""SQLite-backed checkpoint for crash-proof progress tracking.

Two tables
----------
``tasks``  — one row per (url, year) capture attempt:

    * ``completed``   — screenshot + text saved successfully.
    * ``no_snapshot``  — no Wayback Machine snapshot exists for that URL/year.
    * ``failed``       — snapshot found but capture failed (will be retried).

``url_snapshots`` — cache of the bulk-discovery phase: for each URL,
which years have a Wayback snapshot and which exact archive URL +
timestamp to capture.  Lets us avoid re-querying CDX every time the
scraper resumes, and lets us skip whole years upfront instead of
pinging Wayback once per year just to learn nothing was archived.
"""

import sqlite3
import threading
import os
from datetime import datetime
from typing import Set, Optional, Dict, List, Tuple


class CheckpointDB:
    """
    Thread-safe checkpoint database.

    SQLite requires one connection per thread, so we keep connections in
    ``threading.local()`` and create them lazily.  WAL journal mode allows
    concurrent readers + one writer without blocking.
    """

    def __init__(self, db_path: str):
        self.db_path = db_path
        parent = os.path.dirname(db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._local = threading.local()
        self._init_schema()

    # ── Connection management ─────────────────────────────────────────

    def _conn(self) -> sqlite3.Connection:
        if not hasattr(self._local, "conn") or self._local.conn is None:
            self._local.conn = sqlite3.connect(self.db_path, timeout=30)
            self._local.conn.execute("PRAGMA journal_mode=WAL")
        return self._local.conn

    def _init_schema(self) -> None:
        c = self._conn()
        c.execute("""
            CREATE TABLE IF NOT EXISTS tasks (
                task_id            TEXT PRIMARY KEY,
                university         TEXT NOT NULL,
                site_type          TEXT NOT NULL,
                year               INTEGER NOT NULL,
                url                TEXT NOT NULL,
                status             TEXT NOT NULL,
                wayback_url        TEXT,
                wayback_timestamp  TEXT,
                screenshot_path    TEXT,
                text_path          TEXT,
                error              TEXT,
                completed_at       TEXT NOT NULL
            )
        """)
        # ── Bulk-discovery cache ──────────────────────────────────────
        # One row per (url, year).  ``has_snapshot=0`` means "we asked
        # CDX and confirmed nothing was archived that year" — different
        # from the absence of a row, which means "we haven't asked yet".
        c.execute("""
            CREATE TABLE IF NOT EXISTS url_snapshots (
                url                TEXT NOT NULL,
                year               INTEGER NOT NULL,
                has_snapshot       INTEGER NOT NULL,
                wayback_url        TEXT,
                wayback_timestamp  TEXT,
                discovered_at      TEXT NOT NULL,
                PRIMARY KEY (url, year)
            )
        """)
        # One row per URL we've finished discovering, recording the
        # year-range we covered.  If the user later widens --start-year
        # or --end-year, we'll see the gap and re-query.
        c.execute("""
            CREATE TABLE IF NOT EXISTS url_discovery (
                url                TEXT PRIMARY KEY,
                start_year         INTEGER NOT NULL,
                end_year           INTEGER NOT NULL,
                discovered_at      TEXT NOT NULL
            )
        """)
        c.commit()

    # ── Queries ───────────────────────────────────────────────────────

    def is_done(self, task_id: str) -> bool:
        """True if the task is completed or marked no_snapshot."""
        row = self._conn().execute(
            "SELECT status FROM tasks WHERE task_id = ?", (task_id,)
        ).fetchone()
        return row is not None and row[0] in ("completed", "no_snapshot")

    def get_status(self, task_id: str) -> Optional[str]:
        row = self._conn().execute(
            "SELECT status FROM tasks WHERE task_id = ?", (task_id,)
        ).fetchone()
        return row[0] if row else None

    def get_done_ids(self, include_no_snapshot: bool = True) -> Set[str]:
        """Return the set of task_ids that should be skipped on resume."""
        if include_no_snapshot:
            rows = self._conn().execute(
                "SELECT task_id FROM tasks WHERE status IN ('completed', 'no_snapshot')"
            ).fetchall()
        else:
            rows = self._conn().execute(
                "SELECT task_id FROM tasks WHERE status = 'completed'"
            ).fetchall()
        return {r[0] for r in rows}

    def get_failed_ids(self) -> Set[str]:
        rows = self._conn().execute(
            "SELECT task_id FROM tasks WHERE status = 'failed'"
        ).fetchall()
        return {r[0] for r in rows}

    def count_by_status(self) -> Dict[str, int]:
        rows = self._conn().execute(
            "SELECT status, COUNT(*) FROM tasks GROUP BY status"
        ).fetchall()
        return dict(rows)

    def total_completed(self) -> int:
        row = self._conn().execute(
            "SELECT COUNT(*) FROM tasks WHERE status = 'completed'"
        ).fetchone()
        return row[0]

    # ── Mutations ─────────────────────────────────────────────────────

    def mark(
        self,
        task_id: str,
        university: str,
        site_type: str,
        year: int,
        url: str,
        status: str,
        wayback_url: str | None = None,
        wayback_timestamp: str | None = None,
        screenshot_path: str | None = None,
        text_path: str | None = None,
        error: str | None = None,
    ) -> None:
        """Insert or update a task record."""
        self._conn().execute(
            """
            INSERT OR REPLACE INTO tasks
                (task_id, university, site_type, year, url, status,
                 wayback_url, wayback_timestamp, screenshot_path, text_path,
                 error, completed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                task_id, university, site_type, year, url, status,
                wayback_url, wayback_timestamp, screenshot_path, text_path,
                error, datetime.now().isoformat(),
            ),
        )
        self._conn().commit()

    # ── Bulk-discovery cache ──────────────────────────────────────────

    def is_url_discovered(
        self, url: str, start_year: int, end_year: int
    ) -> bool:
        """True if we've already run discovery covering this year range."""
        row = self._conn().execute(
            "SELECT start_year, end_year FROM url_discovery WHERE url = ?",
            (url,),
        ).fetchone()
        if not row:
            return False
        cached_start, cached_end = row
        return cached_start <= start_year and cached_end >= end_year

    def record_url_discovery(
        self,
        url: str,
        start_year: int,
        end_year: int,
        year_snapshots: Dict[int, Tuple[str, str]],
    ) -> None:
        """
        Persist a bulk-discovery result.

        Writes one ``url_snapshots`` row per year in the range — even
        if no snapshot exists (``has_snapshot=0``) so we can answer
        "was this year already checked?" without ambiguity.
        """
        now = datetime.now().isoformat()
        c = self._conn()
        for year in range(start_year, end_year + 1):
            snap = year_snapshots.get(year)
            if snap is None:
                c.execute(
                    """INSERT OR REPLACE INTO url_snapshots
                       (url, year, has_snapshot, wayback_url,
                        wayback_timestamp, discovered_at)
                       VALUES (?, ?, 0, NULL, NULL, ?)""",
                    (url, year, now),
                )
            else:
                wb_url, ts = snap
                c.execute(
                    """INSERT OR REPLACE INTO url_snapshots
                       (url, year, has_snapshot, wayback_url,
                        wayback_timestamp, discovered_at)
                       VALUES (?, ?, 1, ?, ?, ?)""",
                    (url, year, wb_url, ts, now),
                )
        c.execute(
            """INSERT OR REPLACE INTO url_discovery
               (url, start_year, end_year, discovered_at)
               VALUES (?, ?, ?, ?)""",
            (url, start_year, end_year, now),
        )
        c.commit()

    def get_year_snapshot(
        self, url: str, year: int
    ) -> Optional[Tuple[Optional[str], Optional[str], bool]]:
        """
        Return ``(wayback_url, timestamp, has_snapshot)`` for a cached
        (url, year), or ``None`` if discovery hasn't run for it yet.

        ``has_snapshot=False`` distinguishes "we know there is no
        snapshot" from "we don't know yet".
        """
        row = self._conn().execute(
            """SELECT wayback_url, wayback_timestamp, has_snapshot
               FROM url_snapshots WHERE url = ? AND year = ?""",
            (url, year),
        ).fetchone()
        if not row:
            return None
        wb_url, ts, has = row
        return (wb_url, ts, bool(has))

    def discovery_summary(self) -> Dict[str, int]:
        """Return aggregate counts of the bulk-discovery cache."""
        c = self._conn()
        urls = c.execute("SELECT COUNT(*) FROM url_discovery").fetchone()[0]
        with_snap = c.execute(
            "SELECT COUNT(*) FROM url_snapshots WHERE has_snapshot = 1"
        ).fetchone()[0]
        without_snap = c.execute(
            "SELECT COUNT(*) FROM url_snapshots WHERE has_snapshot = 0"
        ).fetchone()[0]
        return {
            "urls_discovered": urls,
            "year_rows_with_snapshot": with_snap,
            "year_rows_without_snapshot": without_snap,
        }

    # ── Export ─────────────────────────────────────────────────────────

    def export_all(self) -> List[Dict]:
        """Return every row as a list of dicts (for JSON export)."""
        conn = self._conn()
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT * FROM tasks ORDER BY university, site_type, year"
        ).fetchall()
        conn.row_factory = None
        return [dict(r) for r in rows]
