"""Env-driven settings. Every field is overridable via NEXUM_<FIELDNAME>."""

from __future__ import annotations

import os
from dataclasses import dataclass, fields
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    broker: str = "localhost:19092"
    topic_posts: str = "posts.raw"
    topic_bursts: str = "bursts"
    jetstream_url: str = "wss://jetstream2.us-east.bsky.network/subscribe"
    cursor_file: Path = Path("data/cursor.txt")
    cursor_rewind_s: int = 5
    discord_webhook: str = ""
    window_s: int = 60
    step_s: int = 15
    z_threshold: float = 3.0
    min_count: int = 10
    ema_alpha: float = 0.1
    min_windows: int = 20
    cooldown_s: int = 900
    state_dir: Path = Path("state")
    parquet_dir: Path = Path("data/parquet")
    batch_max_events: int = 5000
    batch_max_s: int = 60
    dashboard_port: int = 8765

    @classmethod
    def from_env(cls) -> Settings:
        kwargs: dict[str, object] = {}
        for f in fields(cls):
            raw = os.environ.get(f"NEXUM_{f.name.upper()}")
            if raw is None:
                continue
            if f.type in ("int", int):
                kwargs[f.name] = int(raw)
            elif f.type in ("float", float):
                kwargs[f.name] = float(raw)
            elif f.type in ("Path", Path):
                kwargs[f.name] = Path(raw)
            else:
                kwargs[f.name] = raw
        return cls(**kwargs)  # type: ignore[arg-type]
