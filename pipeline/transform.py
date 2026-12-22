"""Clean, validate and pseudonymise raw records.

Returns (clean, quarantine, stats). Nothing is silently dropped: every input
row ends up in clean, quarantine or the duplicate count, so the run can be
reconciled exactly.
"""
import hashlib
import hmac
from datetime import datetime

import pandas as pd

from .config import HASH_KEY, MAX_DURATION_SEC, REQUIRED


def pseudonymise(value: str) -> str:
    # Keyed HMAC, not a plain hash: phone numbers are a small space and a
    # plain SHA-256 could be reversed by hashing every possible number.
    return hmac.new(HASH_KEY, value.encode(), hashlib.sha256).hexdigest()[:20]


def transform(raw: pd.DataFrame, now: datetime | None = None):
    now = now or datetime.now()
    df = raw.copy()
    rows_in = len(df)

    # 1. exact duplicates inside the file
    df = df.drop_duplicates(subset=["record_id"], keep="first")
    duplicates = rows_in - len(df)

    # 2. type conversion (errors become NaN/NaT and are caught below)
    df["start_time_parsed"] = pd.to_datetime(df["start_time"], errors="coerce")
    df["duration_num"] = pd.to_numeric(df["duration_sec"], errors="coerce")
    df["bytes_num"] = pd.to_numeric(df.get("bytes_used", 0), errors="coerce").fillna(0)

    # 3. validation rules, each with a readable reason
    reasons = pd.Series("", index=df.index)

    def flag(mask, reason):
        nonlocal reasons
        reasons = reasons.where(~mask | (reasons != ""), reason)

    for col in REQUIRED:
        flag(df[col].str.strip() == "", f"missing {col}")
    flag(df["start_time_parsed"].isna(), "invalid start_time")
    flag(df["start_time_parsed"] > now, "start_time in the future")
    flag(df["duration_num"].isna(), "invalid duration")
    flag(df["duration_num"] < 0, "negative duration")
    flag(df["duration_num"] > MAX_DURATION_SEC, "duration above limit")

    bad = reasons != ""
    quarantine = raw.loc[df.index[bad]].copy()
    quarantine["reason"] = reasons[bad].values

    good = df[~bad]
    clean = pd.DataFrame({
        "record_id": good["record_id"],
        "subscriber_key": good["msisdn"].map(pseudonymise),
        "start_time": good["start_time_parsed"].dt.strftime("%Y-%m-%d %H:%M:%S"),
        "usage_date": good["start_time_parsed"].dt.strftime("%Y-%m-%d"),
        "duration_sec": good["duration_num"].astype(int),
        "bytes_used": good["bytes_num"].astype(int),
        "cell_id": good["cell_id"],
        "source_system": good["source_system"],
        "source_file": good["source_file"],
    })

    stats = {
        "rows_in": rows_in,
        "duplicates_in_file": duplicates,
        "quarantined": len(quarantine),
        "clean": len(clean),
    }
    assert stats["clean"] + stats["quarantined"] + stats["duplicates_in_file"] == rows_in
    return clean, quarantine, stats
