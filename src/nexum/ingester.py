"""Jetstream -> Redpanda ingester.

At-least-once story: the persisted cursor never outruns Kafka delivery — while
messages are in flight, only the delivery-acked watermark may be saved, so a crash
or broker outage replays (never skips) events. Resumed with a rewind on reconnect;
any delivery failure crashes the process so systemd restarts it from the cursor.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import time

import websockets
from confluent_kafka import Producer

from .config import Settings
from .cursor import CursorStore
from .events import POST_COLLECTION

log = logging.getLogger(__name__)

CURSOR_SAVE_INTERVAL_S = 5.0
RATE_LOG_INTERVAL_S = 10.0
RECONNECT_DELAY_S = 3.0


def build_url(cfg: Settings, cursor_us: int | None) -> str:
    url = f"{cfg.jetstream_url}?wantedCollections={POST_COLLECTION}"
    if cursor_us is not None:
        url += f"&cursor={max(cursor_us - cfg.cursor_rewind_s * 1_000_000, 0)}"
    return url


class DeliveryFailure(RuntimeError):
    pass


class Ingester:
    def __init__(self, cfg: Settings) -> None:
        self.cfg = cfg
        self.store = CursorStore(cfg.cursor_file)
        self.producer = Producer(
            {
                "bootstrap.servers": cfg.broker,
                "enable.idempotence": True,
                "linger.ms": 50,
                "compression.type": "lz4",
            }
        )
        self.cursor_us = self.store.load()
        self.acked_us: int | None = None
        self.produced = 0
        self.acked = 0
        self.failed = False

    def safe_cursor(self) -> int | None:
        """The highest time_us proven durable: with messages in flight only the
        delivery-acked watermark counts (delivery failures can surface as late as
        message.timeout.ms, far beyond the rewind window)."""
        if self.produced == self.acked:
            return self.cursor_us
        return self.acked_us

    def _on_delivery(self, err: object, time_us: int) -> None:
        if err is not None:
            log.error("kafka delivery failed: %s", err)
            self.failed = True
            return
        self.acked += 1
        self.acked_us = max(self.acked_us or 0, time_us)

    def _produce(self, key: str, value: bytes, time_us: int) -> None:
        def on_delivery(err: object, _msg: object, t: int = time_us) -> None:
            self._on_delivery(err, t)

        while True:
            try:
                self.producer.produce(
                    self.cfg.topic_posts,
                    key=key,
                    value=value,
                    timestamp=time_us // 1000,
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                self.producer.poll(0.5)  # backpressure: drain the queue, then retry
        self.produced += 1
        self.producer.poll(0)
        if self.failed:
            # crash -> systemd restarts from last saved cursor (rewound), re-ingesting the gap
            raise DeliveryFailure("kafka delivery failed; exiting to resume from cursor")

    async def run(self) -> None:
        while True:
            url = build_url(self.cfg, self.safe_cursor())
            log.info("connecting: %s", url)
            try:
                await self._consume(url)
            except (OSError, websockets.WebSocketException) as exc:
                log.warning(
                    "jetstream disconnected: %s — reconnecting in %ss", exc, RECONNECT_DELAY_S
                )
                await asyncio.sleep(RECONNECT_DELAY_S)

    async def _consume(self, url: str) -> None:
        last_save = last_rate_log = time.monotonic()
        rate_count = 0
        async with websockets.connect(url) as ws:
            async for raw in ws:
                data = raw if isinstance(raw, bytes) else raw.encode()
                event = json.loads(data)
                time_us = event.get("time_us")
                if isinstance(time_us, int):
                    self.cursor_us = time_us
                commit = event.get("commit") or {}
                if event.get("kind") == "commit" and commit.get("operation") == "create":
                    self._produce(event.get("did", ""), data, int(time_us or 0))
                    rate_count += 1
                now = time.monotonic()
                if now - last_save >= CURSOR_SAVE_INTERVAL_S:
                    safe = self.safe_cursor()
                    if safe:
                        self.store.save(safe)
                    last_save = now
                if now - last_rate_log >= RATE_LOG_INTERVAL_S:
                    log.info(
                        "ingest rate: %.1f posts/s (total %d)",
                        rate_count / (now - last_rate_log),
                        self.produced,
                    )
                    rate_count = 0
                    last_rate_log = now

    def shutdown(self) -> None:
        remaining = self.producer.flush(5)
        if remaining:
            log.warning("%d messages still undelivered at shutdown", remaining)
        safe = self.safe_cursor()
        if safe:
            self.store.save(safe)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    ingester = Ingester(Settings.from_env())
    try:
        asyncio.run(ingester.run())
    except KeyboardInterrupt:
        pass
    except DeliveryFailure:
        ingester.shutdown()
        sys.exit(1)
    finally:
        ingester.shutdown()


if __name__ == "__main__":
    main()
