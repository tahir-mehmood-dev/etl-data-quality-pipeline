import sqlite3
from datetime import datetime

import pandas as pd

SCHEMA = """
CREATE TABLE IF NOT EXISTS fact_usage (
    record_id      TEXT PRIMARY KEY,
    subscriber_key TEXT NOT NULL,
    start_time     TEXT NOT NULL,
    usage_date     TEXT NOT NULL,
    duration_sec   INTEGER NOT NULL,
    bytes_used     INTEGER NOT NULL,
    cell_id        TEXT,
    source_system  TEXT NOT NULL,
    source_file    TEXT NOT NULL,
    loaded_at      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quarantine (
    record_id TEXT, source_file TEXT, reason TEXT, raw_row TEXT, quarantined_at TEXT
);
CREATE TABLE IF NOT EXISTS load_audit (
    source_file TEXT, file_sha256 TEXT, status TEXT,
    rows_in INTEGER, duplicates_in_file INTEGER, quarantined INTEGER,
    inserted INTEGER, updated INTEGER, run_at TEXT
);
CREATE INDEX IF NOT EXISTS ix_usage_date ON fact_usage(usage_date);
"""


def connect(path) -> sqlite3.Connection:
    con = sqlite3.connect(path)
    con.executescript(SCHEMA)
    return con


def already_loaded(con, sha: str) -> bool:
    row = con.execute(
        "SELECT 1 FROM load_audit WHERE file_sha256 = ? AND status = 'loaded'", (sha,)
    ).fetchone()
    return row is not None


def load(con, clean: pd.DataFrame, quarantine: pd.DataFrame, stats: dict,
         source_file: str, sha: str) -> dict:
    """Upsert clean rows and log the run. One transaction: all or nothing."""
    now = datetime.now().isoformat(timespec="seconds")
    with con:  # commits on success, rolls back on any error
        before = con.execute("SELECT COUNT(*) FROM fact_usage").fetchone()[0]
        rows = [tuple(r) + (now,) for r in clean.itertuples(index=False)]
        con.executemany(
            """INSERT INTO fact_usage VALUES (?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(record_id) DO UPDATE SET
                 subscriber_key=excluded.subscriber_key,
                 start_time=excluded.start_time, usage_date=excluded.usage_date,
                 duration_sec=excluded.duration_sec, bytes_used=excluded.bytes_used,
                 cell_id=excluded.cell_id, source_system=excluded.source_system,
                 source_file=excluded.source_file, loaded_at=excluded.loaded_at""",
            rows,
        )
        after = con.execute("SELECT COUNT(*) FROM fact_usage").fetchone()[0]
        inserted = after - before
        updated = len(rows) - inserted

        con.executemany(
            "INSERT INTO quarantine VALUES (?,?,?,?,?)",
            [(r.get("record_id", ""), source_file, r["reason"],
              str({k: v for k, v in r.items() if k != "reason"}), now)
             for r in quarantine.to_dict("records")],
        )
        con.execute(
            "INSERT INTO load_audit VALUES (?,?,?,?,?,?,?,?,?)",
            (source_file, sha, "loaded", stats["rows_in"], stats["duplicates_in_file"],
             stats["quarantined"], inserted, updated, now),
        )
    return {"inserted": inserted, "updated": updated}
