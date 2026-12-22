import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
INCOMING = ROOT / "data" / "incoming"
REPORTS = ROOT / "reports"
DB_PATH = Path(os.getenv("PIPELINE_DB", ROOT / "warehouse.db"))

# Secret key for pseudonymising subscriber numbers. In production this comes
# from a secret manager, never from code. The default is for the demo only.
HASH_KEY = os.getenv("PIPELINE_HASH_KEY", "demo-key-change-me").encode()

MAX_DURATION_SEC = 6 * 3600
REQUIRED = ["record_id", "msisdn", "start_time", "duration_sec", "source_system"]
