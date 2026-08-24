"""Persist the Jetstream cursor (time_us) across restarts. At-least-once on resume."""

from __future__ import annotations

from pathlib import Path


class CursorStore:
    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> int | None:
        try:
            return int(self.path.read_text().strip())
        except (FileNotFoundError, ValueError):
            return None

    def save(self, time_us: int) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(str(time_us))
        tmp.replace(self.path)
