from datetime import datetime

import pandas as pd
import pytest

from pipeline import config
from pipeline.load import connect, load
from pipeline.transform import pseudonymise, transform

NOW = datetime(2026, 12, 10)


def raw(rows):
    df = pd.DataFrame(rows, dtype=str)
    df["source_file"] = "test.csv"
    return df


def row(**kw):
    base = dict(record_id="r1", msisdn="03001234567", start_time="2026-12-01 10:00:00",
                duration_sec="60", bytes_used="100", cell_id="CELL001", source_system="SWITCH_A")
    base.update(kw)
    return base


def test_every_row_is_accounted_for():
    df = raw([row(), row(), row(record_id="r2", msisdn=""), row(record_id="r3")])
    clean, quarantine, stats = transform(df, now=NOW)
    assert stats == {"rows_in": 4, "duplicates_in_file": 1, "quarantined": 1, "clean": 2}


@pytest.mark.parametrize("override, reason", [
    (dict(msisdn=""), "missing msisdn"),
    (dict(duration_sec="-5"), "negative duration"),
    (dict(duration_sec="abc"), "invalid duration"),
    (dict(start_time="2031-01-01 00:00:00"), "start_time in the future"),
    (dict(start_time="not a date"), "invalid start_time"),
])
def test_bad_rows_are_quarantined_with_reason(override, reason):
    clean, quarantine, _ = transform(raw([row(**override)]), now=NOW)
    assert clean.empty
    assert quarantine["reason"].iloc[0] == reason


def test_phone_numbers_are_never_stored_raw():
    clean, _, _ = transform(raw([row()]), now=NOW)
    key = clean["subscriber_key"].iloc[0]
    assert "03001234567" not in key
    assert key == pseudonymise("03001234567")  # stable, so records still join


def test_reloading_the_same_data_does_not_duplicate(tmp_path):
    con = connect(tmp_path / "wh.db")
    clean, quarantine, stats = transform(raw([row(), row(record_id="r2")]), now=NOW)
    first = load(con, clean, quarantine, stats, "test.csv", "sha1")
    second = load(con, clean, quarantine, stats, "test.csv", "sha1")
    assert first == {"inserted": 2, "updated": 0}
    assert second == {"inserted": 0, "updated": 2}
    assert con.execute("SELECT COUNT(*) FROM fact_usage").fetchone()[0] == 2


def test_late_record_updates_instead_of_duplicating(tmp_path):
    con = connect(tmp_path / "wh.db")
    c1, q1, s1 = transform(raw([row(duration_sec="60")]), now=NOW)
    load(con, c1, q1, s1, "day1.csv", "a")
    c2, q2, s2 = transform(raw([row(duration_sec="90")]), now=NOW)  # corrected re-send
    load(con, c2, q2, s2, "day2.csv", "b")
    assert con.execute("SELECT duration_sec FROM fact_usage").fetchall() == [(90,)]
