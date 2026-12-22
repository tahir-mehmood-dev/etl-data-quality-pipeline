"""Create synthetic usage files (fake data only) to demo the pipeline.

Each file mimics a daily export from a network source system and deliberately
contains problems a real feed has: duplicates, missing IDs, negative durations,
timestamps from the future and records re-sent from the previous day.
"""
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)
OUT = Path(__file__).parent / "data" / "incoming"
SOURCES = ["SWITCH_A", "SWITCH_B"]


def fake_number():
    return "0300" + "".join(random.choice("0123456789") for _ in range(7))


def make_day(day: datetime, n: int = 400):
    rows, numbers = [], [fake_number() for _ in range(60)]
    for i in range(n):
        start = day + timedelta(seconds=random.randint(0, 86399))
        rows.append({
            "record_id": f"{day:%Y%m%d}-{i:05d}",
            "msisdn": random.choice(numbers),
            "start_time": start.strftime("%Y-%m-%d %H:%M:%S"),
            "duration_sec": random.randint(1, 1800),
            "bytes_used": random.randint(0, 5_000_000),
            "cell_id": f"CELL{random.randint(1, 40):03d}",
            "source_system": random.choice(SOURCES),
        })
    # --- inject realistic problems ---
    rows += random.sample(rows, 8)                       # exact duplicates
    for r in random.sample(rows, 3):
        r["msisdn"] = ""                                 # missing subscriber
    for r in random.sample(rows, 2):
        r["duration_sec"] = -5                           # impossible value
    bad = random.choice(rows)
    bad["start_time"] = "2031-01-01 00:00:00"            # future timestamp
    return rows


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    first = datetime(2026, 12, 1)
    previous = []
    for d in range(3):
        day = first + timedelta(days=d)
        rows = make_day(day)
        rows += previous[:5]                             # late re-sent records
        previous = rows
        path = OUT / f"usage_{day:%Y%m%d}.csv"
        with path.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            w.writeheader()
            w.writerows(rows)
        print(f"wrote {path.name}: {len(rows)} rows")


if __name__ == "__main__":
    main()
