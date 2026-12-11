"""Structured, per-task logging for the pipeline orchestrator.

Emits one JSON object per line (JSONL) to stdout and, when a run directory is
provided, mirrors the same stream to ``<run_dir>/pipeline.log``.
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any


class EventLogger:
    """Minimal structured event logger with optional file mirroring."""

    def __init__(self, stream: IO[str] | None = None, log_format: str = "json") -> None:
        self._stream = stream or sys.stdout
        self._format = log_format
        self._file: IO[str] | None = None

    def attach_file(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._file = path.open("a", encoding="utf-8")

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None

    def emit(self, event: str, level: str = "INFO", **fields: Any) -> None:
        payload: dict[str, Any] = {
            "ts": datetime.now(UTC).isoformat(),
            "level": level,
            "event": event,
            **fields,
        }
        line = json.dumps(payload, default=str)
        if self._format == "json":
            self._stream.write(line + "\n")
        else:
            self._stream.write(_format_text(payload) + "\n")
        self._stream.flush()
        if self._file is not None:
            self._file.write(line + "\n")
            self._file.flush()


def _format_text(payload: dict[str, Any]) -> str:
    ts = payload.pop("ts", "")
    level = payload.pop("level", "")
    event = payload.pop("event", "")
    rest = " ".join(f"{key}={value}" for key, value in payload.items())
    return f"{ts} {level} {event} {rest}".rstrip()
