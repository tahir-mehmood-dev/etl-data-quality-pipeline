"""Run the pipeline over every new file in data/incoming.

    python -m pipeline.run            # process new files
    python -m pipeline.run --force    # reprocess files already loaded

Safe to rerun: a file whose SHA-256 is already in load_audit is skipped, and
loads are upserts inside one transaction, so reprocessing never duplicates rows.
"""
import argparse
import csv
import logging
from datetime import datetime

from . import config
from .extract import file_sha256, read_file
from .load import already_loaded, connect, load
from .quality import run_checks
from .transform import transform

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("pipeline")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true", help="reprocess already-loaded files")
    args = ap.parse_args(argv)

    con = connect(config.DB_PATH)
    config.REPORTS.mkdir(exist_ok=True)
    report_rows, failed_checks = [], 0

    files = sorted(config.INCOMING.glob("*.csv"))
    if not files:
        log.warning("no files in %s (run generate_sample_data.py first)", config.INCOMING)
        return 1

    for path in files:
        sha = file_sha256(path)
        if already_loaded(con, sha) and not args.force:
            log.info("skip %s (already loaded)", path.name)
            continue

        raw = read_file(path)
        clean, quarantine, stats = transform(raw)
        result = load(con, clean, quarantine, stats, path.name, sha)
        checks = run_checks(con, path.name)

        log.info("%s: in=%d dup=%d quarantined=%d inserted=%d updated=%d",
                 path.name, stats["rows_in"], stats["duplicates_in_file"],
                 stats["quarantined"], result["inserted"], result["updated"])
        for name, ok, detail in checks:
            (log.info if ok else log.error)("  [%s] %s - %s", "PASS" if ok else "FAIL", name, detail)
            failed_checks += 0 if ok else 1

        report_rows.append({"file": path.name, **stats, **result,
                            "checks_failed": sum(1 for _, ok, _ in checks if not ok)})

    if report_rows:
        out = config.REPORTS / f"run_report_{datetime.now():%Y%m%d_%H%M%S}.csv"
        with out.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(report_rows[0].keys()))
            w.writeheader()
            w.writerows(report_rows)
        log.info("report written: %s", out.relative_to(config.ROOT))

    # Non-zero exit lets a scheduler (cron, Airflow, Cloud Run) raise an alert.
    return 2 if failed_checks else 0


if __name__ == "__main__":
    raise SystemExit(main())
