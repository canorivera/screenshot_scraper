"""
Wayback Machine University Website Scraper
===========================================

CLI entry point.  Four commands:

    python main.py discover — bulk-query CDX for which years have
                              snapshots (caches result in checkpoint).
    python main.py scrape   — run (or resume) the scraper.  Runs
                              discovery first if it hasn't been done.
    python main.py status   — show checkpoint statistics.
    python main.py export   — dump checkpoint to a JSON file.

Run ``python main.py <command> --help`` for full options.
"""

import argparse
import json
import os
import sys
from datetime import datetime

from src.orchestrator import Orchestrator
from src.checkpoint import CheckpointDB


# ── Commands ──────────────────────────────────────────────────────────


def cmd_scrape(args: argparse.Namespace) -> None:
    orch = Orchestrator(
        config_file=args.config,
        output_dir=args.output,
        num_workers=args.workers,
        max_retries=args.retries,
        patient=args.patient,
        main_only=args.main_only,
        start_year=args.start_year,
        end_year=args.end_year,
        page_load_timeout=args.page_timeout,
        image_load_wait=args.image_wait,
    )
    tasks = orch.build_tasks(
        university_names=args.universities,
        retry_no_snapshot=args.retry_no_snapshot,
        skip_discovery=args.skip_discovery,
    )
    orch.run(tasks)


def cmd_discover(args: argparse.Namespace) -> None:
    """Run only the bulk CDX discovery phase, then exit.

    Useful for splitting the run into two safer chunks: discovery
    (low traffic, fast) and capture (high traffic, slow).  If you're
    being IP-blocked by Wayback during full ``scrape`` runs, running
    discovery in advance lets you do the noisy capture phase against
    a fully-cached year map.
    """
    orch = Orchestrator(
        config_file=args.config,
        output_dir=args.output,
        num_workers=1,           # discovery uses its own internal pool
        max_retries=args.retries,
        patient=args.patient,
        main_only=args.main_only,
        start_year=args.start_year,
        end_year=args.end_year,
    )
    # Build the URL list the same way build_tasks does, then run only
    # the discovery half.
    unis = orch.universities
    if args.universities:
        low = [n.lower() for n in args.universities]
        unis = [u for u in unis if any(n in u.name.lower() for n in low)]
    urls = []
    for uni in unis:
        urls.append(uni.main_url)
        if not args.main_only:
            urls.extend(p.url for p in uni.programs)
    urls = sorted(set(urls))

    print(f"Discovering snapshots for {len(urls)} URLs "
          f"(years {args.start_year}-{args.end_year})...")
    orch.discover_snapshots(urls)

    # Print a quick summary of what we now have cached.
    summary = orch.checkpoint.discovery_summary()
    print(f"\nDiscovery cache: {summary}")


def cmd_status(args: argparse.Namespace) -> None:
    db_path = os.path.join(args.output, "checkpoint.db")
    if not os.path.exists(db_path):
        print(f"No checkpoint found at {db_path}")
        return
    db = CheckpointDB(db_path)
    counts = db.count_by_status()
    total = sum(counts.values())
    print(f"\nCheckpoint: {db_path}")
    print(f"Total recorded: {total}")
    for status, count in sorted(counts.items()):
        pct = count / total * 100 if total else 0
        print(f"  {status:>12}: {count:>6}  ({pct:.1f}%)")


def cmd_export(args: argparse.Namespace) -> None:
    db_path = os.path.join(args.output, "checkpoint.db")
    if not os.path.exists(db_path):
        print(f"No checkpoint found at {db_path}")
        return
    db = CheckpointDB(db_path)
    rows = db.export_all()
    with open(args.file, "w", encoding="utf-8") as fh:
        json.dump(
            {"results": rows, "exported_at": datetime.now().isoformat()},
            fh,
            indent=2,
            ensure_ascii=False,
        )
    print(f"Exported {len(rows)} records -> {args.file}")


# ── Argument parser ───────────────────────────────────────────────────


def build_parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(
        description="Wayback Machine University Website Scraper",
    )
    sub = root.add_subparsers(dest="command")

    # ---- scrape --------------------------------------------------------
    p = sub.add_parser(
        "scrape",
        help="Run the scraper (auto-resumes from checkpoint)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=(
            "Scrape archived university websites from the Wayback Machine.\n\n"
            "The scraper automatically resumes from the last checkpoint.\n"
            "Failed tasks are re-attempted on every run.\n"
            "Tasks with no Wayback snapshot are skipped unless\n"
            "--retry-no-snapshot is passed."
        ),
    )
    p.add_argument(
        "--config", default="universities.json",
        help="University config JSON (default: universities.json)",
    )
    p.add_argument(
        "--output", "-o", default="output",
        help="Output directory (default: output)",
    )
    p.add_argument("--start-year", type=int, default=2000)
    p.add_argument("--end-year", type=int, default=2026)
    p.add_argument(
        "--workers", "-w", type=int, default=4,
        help="Number of parallel browser workers (default: 4)",
    )
    p.add_argument(
        "--retries", type=int, default=5,
        help="Max retry attempts per task (default: 5)",
    )
    p.add_argument(
        "--patient", action="store_true",
        help="Use longer delays — better for slow / unstable networks",
    )
    p.add_argument(
        "--main-only", action="store_true",
        help="Only scrape main university URLs, skip program-specific pages",
    )
    p.add_argument(
        "--universities", nargs="+", metavar="NAME",
        help="Only scrape universities whose name contains NAME (substring)",
    )
    p.add_argument(
        "--retry-no-snapshot", action="store_true",
        help="Also retry tasks that previously had no Wayback snapshot",
    )
    p.add_argument(
        "--skip-discovery", action="store_true",
        help=(
            "Skip the bulk-CDX discovery phase.  Use this only if you're "
            "sure you've already cached every URL you care about (e.g. "
            "via 'main.py discover'), or if Wayback is fully unreachable "
            "and you want to retry the capture half against the existing "
            "cache."
        ),
    )
    p.add_argument(
        "--page-timeout", type=int, default=60,
        help="Selenium page-load timeout in seconds (default: 60)",
    )
    p.add_argument(
        "--image-wait", type=int, default=8,
        help="Max seconds to wait for images to load (default: 8)",
    )

    # ---- discover ------------------------------------------------------
    p = sub.add_parser(
        "discover",
        help="Bulk-query CDX for which years each URL has snapshots",
        description=(
            "Run only the snapshot-discovery phase.\n\n"
            "One CDX call per URL covers the entire year range (vs the\n"
            "27 separate calls the old per-(URL, year) approach made),\n"
            "so this is the cheapest phase by far.  Caches results in\n"
            "the checkpoint DB; subsequent 'scrape' runs reuse them."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--config", default="universities.json")
    p.add_argument("--output", "-o", default="output")
    p.add_argument("--start-year", type=int, default=2000)
    p.add_argument("--end-year", type=int, default=2026)
    p.add_argument("--main-only", action="store_true")
    p.add_argument("--universities", nargs="+", metavar="NAME")
    p.add_argument("--retries", type=int, default=5)
    p.add_argument("--patient", action="store_true")

    # ---- status --------------------------------------------------------
    p = sub.add_parser("status", help="Show checkpoint statistics")
    p.add_argument("--output", "-o", default="output")

    # ---- export --------------------------------------------------------
    p = sub.add_parser("export", help="Export checkpoint to JSON")
    p.add_argument("--output", "-o", default="output")
    p.add_argument(
        "--file", "-f", default="metadata_export.json",
        help="Output file (default: metadata_export.json)",
    )

    return root


# ── Main ──────────────────────────────────────────────────────────────


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    dispatch = {
        "scrape": cmd_scrape,
        "discover": cmd_discover,
        "status": cmd_status,
        "export": cmd_export,
    }

    handler = dispatch.get(args.command)
    if handler:
        handler(args)
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
