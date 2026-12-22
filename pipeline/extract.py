import hashlib
from pathlib import Path

import pandas as pd


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def read_file(path: Path) -> pd.DataFrame:
    # Read everything as text first: type conversion happens in transform,
    # so a bad value becomes a quarantined row, not a crashed run.
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df["source_file"] = path.name
    return df
