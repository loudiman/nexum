"""Archive posts.raw to Parquet. At-least-once: offsets commit only after a file lands."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer

from .config import Settings
from .events import post_from_event

log = logging.getLogger(__name__)

SCHEMA = pa.schema(
    [
        ("did", pa.string()),
        ("rkey", pa.string()),
        ("time_us", pa.int64()),
        ("created_at", pa.string()),
        ("text", pa.string()),
        ("langs", pa.list_(pa.string())),
        ("hashtags", pa.list_(pa.string())),
    ]
)


class ParquetBatcher:
    """Buffers post dicts; flushes to a date-partitioned Parquet file on size or age."""

    def __init__(
        self,
        out_dir: Path,
        max_events: int,
        max_s: float,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        self.out_dir = out_dir
        self.max_events = max_events
        self.max_s = max_s
        self.now = now
        self.rows: list[dict] = []
        self.started: float | None = None

    def add(self, post: dict) -> Path | None:
        if self.started is None:
            self.started = self.now()
        self.rows.append(post)
        if len(self.rows) >= self.max_events or self.due():
            return self.flush()
        return None

    def due(self) -> bool:
        return self.started is not None and self.now() - self.started >= self.max_s

    def flush(self) -> Path | None:
        if not self.rows:
            self.started = None
            return None
        first_us = int(self.rows[0]["time_us"])
        day = datetime.fromtimestamp(first_us / 1e6, tz=UTC).strftime("%Y-%m-%d")
        path = self.out_dir / f"date={day}" / f"{first_us}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(self.rows, schema=SCHEMA), path)
        log.info("archived %d posts -> %s", len(self.rows), path)
        self.rows = []
        self.started = None
        return path


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = Settings.from_env()
    consumer = Consumer(
        {
            "bootstrap.servers": cfg.broker,
            "group.id": "nexum-archiver",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([cfg.topic_posts])
    batcher = ParquetBatcher(cfg.parquet_dir, cfg.batch_max_events, cfg.batch_max_s)
    dirty = False
    try:
        while True:
            msg = consumer.poll(1.0)
            flushed = None
            if msg is None:
                if batcher.due():
                    flushed = batcher.flush()
            elif msg.error():
                log.warning("consumer error: %s", msg.error())
            else:
                dirty = True
                post = post_from_event(json.loads(msg.value()))
                if post is not None:
                    flushed = batcher.add(post.to_dict())
                elif batcher.due():
                    flushed = batcher.flush()
            if flushed is not None and dirty:
                consumer.commit(asynchronous=False)
                dirty = False
    except KeyboardInterrupt:
        pass
    finally:
        if batcher.flush() is not None and dirty:
            consumer.commit(asynchronous=False)
        consumer.close()


if __name__ == "__main__":
    main()
