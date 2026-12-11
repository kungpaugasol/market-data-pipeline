# ingestion/common/config.py
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

REPO_ROOT = Path(__file__).resolve().parents[2]


def _resolve(raw: str | None, default: str) -> Path:
    path = Path(raw).expanduser() if raw else Path(default)
    if not path.is_absolute():
        path = REPO_ROOT / path
    return path.resolve()


BRONZE_ROOT = _resolve(os.getenv("BRONZE_ROOT"), "data/bronze")
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL") or None
UNIVERSE_PATH = _resolve(os.getenv("UNIVERSE_PATH"), "ingestion/universe/equities_universe.csv")
BACKFILL_STATE_ROOT = _resolve(os.getenv("BACKFILL_STATE_ROOT"), "run/backfill")
