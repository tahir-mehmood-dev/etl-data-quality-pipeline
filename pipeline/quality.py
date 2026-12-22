"""Post-load checks on the warehouse. Each returns (check, passed, detail)."""


def run_checks(con, source_file: str):
    results = []

    loaded = con.execute(
        "SELECT COUNT(*) FROM fact_usage WHERE source_file = ?", (source_file,)
    ).fetchone()[0]
    results.append(("rows loaded for file", loaded > 0, f"{loaded} rows"))

    dup = con.execute(
        "SELECT COUNT(*) FROM (SELECT record_id FROM fact_usage GROUP BY record_id HAVING COUNT(*) > 1)"
    ).fetchone()[0]
    results.append(("no duplicate record_id", dup == 0, f"{dup} duplicates"))

    nulls = con.execute(
        "SELECT COUNT(*) FROM fact_usage WHERE subscriber_key IS NULL OR subscriber_key = ''"
    ).fetchone()[0]
    results.append(("no empty subscriber keys", nulls == 0, f"{nulls} empty"))

    neg = con.execute("SELECT COUNT(*) FROM fact_usage WHERE duration_sec < 0").fetchone()[0]
    results.append(("no negative durations", neg == 0, f"{neg} negative"))

    raw_numbers = con.execute(
        "SELECT COUNT(*) FROM fact_usage WHERE subscriber_key GLOB '0[0-9]*' AND LENGTH(subscriber_key) = 11"
    ).fetchone()[0]
    results.append(("no raw phone numbers stored", raw_numbers == 0, f"{raw_numbers} found"))

    days = con.execute(
        "SELECT usage_date, COUNT(*) FROM fact_usage GROUP BY usage_date ORDER BY usage_date"
    ).fetchall()
    if len(days) >= 2:
        counts = [c for _, c in days]
        avg = sum(counts[:-1]) / len(counts[:-1])
        ok = counts[-1] >= 0.5 * avg
        results.append(("daily volume not collapsed", ok,
                        f"latest day {counts[-1]} vs average {avg:.0f}"))
    return results
