"""Data models for the Wayback Machine university scraper."""

from dataclasses import dataclass, field
from typing import Optional
import re
import hashlib
import unicodedata


def slugify(text: str, max_len: int = 80) -> str:
    """
    Convert arbitrary text to a filesystem-safe, deterministic slug.

    - Transliterates accented characters to ASCII (e.g. ñ → n)
    - Lowercases, strips non-alphanumeric characters
    - Truncates long slugs and appends a 6-char hash for uniqueness
    """
    # Decompose unicode → strip combining marks → ASCII
    text = unicodedata.normalize("NFKD", text)
    text = text.encode("ascii", "ignore").decode("ascii")
    text = text.lower().strip()
    text = re.sub(r"[^\w\s-]", "", text)
    text = re.sub(r"[\s_]+", "-", text)
    text = re.sub(r"-+", "-", text).strip("-")
    if not text:
        return "unnamed"
    if len(text) > max_len:
        full_hash = hashlib.sha256(text.encode()).hexdigest()[:6]
        text = text[:max_len - 7] + "-" + full_hash
    return text


def generate_task_id(university_name: str, site_type: str, year: int) -> str:
    """Build a deterministic, human-readable task identifier."""
    return f"{slugify(university_name)}__{slugify(site_type)}__{year}"


# ── Data classes ──────────────────────────────────────────────────────


@dataclass
class Program:
    name: str
    url: str


@dataclass
class University:
    name: str
    main_url: str
    programs: list = field(default_factory=list)


@dataclass
class Task:
    """A single scraping unit: one URL for one year.

    If ``wayback_url`` and ``wayback_timestamp`` are populated (e.g. by
    the bulk-discovery phase) the scraper skips the CDX lookup entirely
    and goes straight to capture — saving one HTTP round-trip per task
    and dramatically cutting traffic to web.archive.org.
    """
    university_name: str
    url: str
    site_type: str          # "main" or the program name
    year: int
    task_id: str = ""
    wayback_url: Optional[str] = None
    wayback_timestamp: Optional[str] = None

    def __post_init__(self):
        if not self.task_id:
            self.task_id = generate_task_id(
                self.university_name, self.site_type, self.year
            )


@dataclass
class TaskResult:
    """Outcome of a single scraping task."""
    task: Task
    success: bool = False
    status: str = ""        # "completed" | "no_snapshot" | "failed"
    wayback_url: Optional[str] = None
    wayback_timestamp: Optional[str] = None
    screenshot_path: Optional[str] = None
    text_path: Optional[str] = None
    error: Optional[str] = None
