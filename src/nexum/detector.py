"""Burst detector: Quix Streams dataflow over posts.raw.

Explodes posts by hashtag, counts hopping windows (RocksDB-backed), z-scores each
closed window against a per-hashtag EMA baseline, and emits bursts to the bursts
topic + Discord. Window time is event time (the ingester stamps messages with the
Jetstream time_us).
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from quixstreams import Application
from quixstreams.dataframe.windows.aggregations import Count, Latest

from .alerts import send_discord
from .config import Settings
from .events import post_from_event
from .stats import zscore_update

log = logging.getLogger(__name__)


def explode_hashtags(event: dict) -> list[dict]:
    post = post_from_event(event)
    if post is None:
        return []
    return [{"tag": tag} for tag in post.hashtags]


def build_app(cfg: Settings) -> Application:
    app = Application(
        broker_address=cfg.broker,
        consumer_group="nexum-detector",
        auto_offset_reset="latest",
        state_dir=str(cfg.state_dir),
    )
    posts = app.topic(cfg.topic_posts, value_deserializer="json")
    bursts = app.topic(cfg.topic_bursts, value_serializer="json")

    def score(value: dict, state: Any) -> dict | None:
        """Per closed window, keyed by hashtag (state is scoped to the key).

        ponytail: the baseline only sees windows where the tag appeared (quix emits
        nothing for empty windows), so it's an EMA over active windows — biased high,
        which makes alerts conservative. Zero-fill it if recall ever matters more.
        """
        count = float(value["count"])
        z, mean, var, n = zscore_update(
            state.get("mean", 0.0), state.get("var", 0.0), state.get("n", 0), count, cfg.ema_alpha
        )
        state.set("mean", mean)
        state.set("var", var)
        state.set("n", n)
        if n <= cfg.min_windows or z < cfg.z_threshold or count < cfg.min_count:
            return None
        if value["end"] - state.get("last_alert_ms", 0) < cfg.cooldown_s * 1000:
            return None
        state.set("last_alert_ms", value["end"])
        return {
            "hashtag": value["tag"],
            "count": int(count),
            "z": round(z, 2),
            "window_start": datetime.fromtimestamp(value["start"] / 1000, tz=UTC).isoformat(),
            "window_end": datetime.fromtimestamp(value["end"] / 1000, tz=UTC).isoformat(),
        }

    def announce(burst: dict) -> dict:
        log.info("BURST %s", burst)
        send_discord(
            cfg.discord_webhook,
            f"\N{BLACK UP-POINTING TRIANGLE} #{burst['hashtag']} is bursting: "
            f"{burst['count']} posts/{cfg.window_s}s (z={burst['z']})",
        )
        return burst

    sdf = app.dataframe(posts)
    sdf = sdf.apply(explode_hashtags, expand=True)
    sdf = sdf.group_by(lambda v: v["tag"], name="by_hashtag")
    sdf = (
        sdf.hopping_window(
            duration_ms=timedelta(seconds=cfg.window_s),
            step_ms=timedelta(seconds=cfg.step_s),
            grace_ms=timedelta(seconds=5),
        )
        .agg(count=Count(), tag=Latest(column="tag"))
        # partition strategy: any key's progress closes windows, so quiet hashtags
        # still emit their finals (default "key" strategy would never close them)
        .final(closing_strategy="partition")
    )
    sdf = sdf.apply(score, stateful=True)
    sdf = sdf.filter(lambda v: v is not None)
    sdf = sdf.apply(announce)
    sdf = sdf.to_topic(bursts)
    return app


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    build_app(Settings.from_env()).run()


if __name__ == "__main__":
    main()
