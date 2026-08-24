"""Live dashboard: FastAPI + SSE over posts.raw and bursts. Read-only observer."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import socket
import threading
import time
from collections import Counter, deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import uvicorn
from confluent_kafka import Consumer
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse

from .config import Settings
from .events import post_from_event

log = logging.getLogger(__name__)

RATE_WINDOW_S = 300
TOP_TAGS = 12


class StreamState:
    """Rolling in-memory view. Kafka consumer threads write, the event loop reads."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.started_at = time.time()
        self.total = 0
        self.per_second: deque[list[int]] = deque(maxlen=RATE_WINDOW_S)  # [epoch_s, count]
        self.tag_buckets: deque[tuple[int, Counter[str]]] = deque(maxlen=RATE_WINDOW_S)
        self.bursts: deque[dict] = deque(maxlen=50)
        self.last_msg_ts = 0.0

    def record_post(self, tags: list[str]) -> None:
        now_s = int(time.time())
        with self.lock:
            self.total += 1
            if self.per_second and self.per_second[-1][0] == now_s:
                self.per_second[-1][1] += 1
            else:
                self.per_second.append([now_s, 1])
            if tags:
                if self.tag_buckets and self.tag_buckets[-1][0] == now_s:
                    self.tag_buckets[-1][1].update(tags)
                else:
                    self.tag_buckets.append((now_s, Counter(tags)))

    def record_burst(self, burst: dict) -> None:
        with self.lock:
            self.bursts.appendleft(burst)

    def snapshot(self) -> dict:
        now_s = int(time.time())
        with self.lock:
            counts = {ts: c for ts, c in self.per_second}
            rates = [counts.get(ts, 0) for ts in range(now_s - RATE_WINDOW_S + 1, now_s + 1)]
            merged: Counter[str] = Counter()
            for ts, bucket in self.tag_buckets:
                if ts > now_s - RATE_WINDOW_S:  # sparse tagging can keep old buckets in the deque
                    merged.update(bucket)
            return {
                "now": now_s,
                "started_at": self.started_at,
                "connected": time.time() - self.last_msg_ts < 10,
                "total": self.total,
                "rate": sum(rates[-10:]) / 10.0,
                "rates": rates,
                "tags": merged.most_common(TOP_TAGS),
                "bursts": list(self.bursts),
            }


def _consume(cfg: Settings, topic: str, state: StreamState, handler) -> None:
    group = f"nexum-dashboard-{socket.gethostname()}-{os.getpid()}-{topic}"
    consumer = Consumer(
        {
            "bootstrap.servers": cfg.broker,
            "group.id": group,
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([topic])
    while True:
        # the loop must survive anything — a dead thread silently freezes the dashboard
        try:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.warning("dashboard consumer error on %s: %s", topic, msg.error())
                continue
            state.last_msg_ts = time.time()
            value = json.loads(msg.value())
            if isinstance(value, dict):
                handler(value)
        except Exception as exc:  # noqa: BLE001
            log.warning("dashboard consumer on %s: %s", topic, exc)
            time.sleep(1)


def build_app(cfg: Settings) -> FastAPI:
    state = StreamState()

    def on_post(event: dict) -> None:
        post = post_from_event(event)
        if post is not None:
            state.record_post(post.hashtags)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        for topic, handler in ((cfg.topic_posts, on_post), (cfg.topic_bursts, state.record_burst)):
            threading.Thread(
                target=_consume, args=(cfg, topic, state, handler), daemon=True
            ).start()
        yield

    app = FastAPI(lifespan=lifespan)

    @app.get("/")
    async def index() -> HTMLResponse:
        return HTMLResponse(PAGE)

    @app.get("/events")
    async def events() -> StreamingResponse:
        async def gen() -> AsyncIterator[str]:
            while True:
                yield f"data: {json.dumps(state.snapshot())}\n\n"
                await asyncio.sleep(1)

        return StreamingResponse(
            gen(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"}
        )

    return app


PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Nexum</title>
<style>
  :root {
    --surface: #10141D; --panel: #171D2A; --edge: #232B3D;
    --ink: #E8EBF2; --ink-2: #98A2B8; --ink-3: #5E6A82;
    --stream: #6E8EE8; --burst: #CE6D30; --burst-ink: #E8A06B;
    --mono: ui-monospace, "SF Mono", "Cascadia Mono", Menlo, Consolas, monospace;
  }
  * { box-sizing: border-box; margin: 0; }
  body {
    background: var(--surface); color: var(--ink); font-family: var(--mono);
    font-size: 14px; line-height: 1.5; padding: 24px; max-width: 1100px; margin: 0 auto;
  }
  header { display: flex; align-items: baseline; gap: 16px; flex-wrap: wrap; margin-bottom: 20px; }
  .wordmark { font-size: 22px; font-weight: 700; letter-spacing: 0.35em; }
  .wordmark span { color: var(--stream); }
  .eyebrow { color: var(--ink-3); font-size: 11px; letter-spacing: 0.2em; text-transform: uppercase; }
  .status { margin-left: auto; display: flex; align-items: center; gap: 8px; color: var(--ink-2); font-size: 12px; }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--ink-3); }
  .dot.live { background: #4CAF7D; }
  .pulse { position: relative; background: var(--panel); border: 1px solid var(--edge); border-radius: 6px; padding: 16px; margin-bottom: 16px; }
  .pulse .label { color: var(--ink-3); font-size: 11px; letter-spacing: 0.2em; text-transform: uppercase; }
  .pulse .big { position: absolute; right: 16px; top: 12px; text-align: right;
                background: var(--panel); padding: 0 0 4px 10px; }
  .pulse .big .n { font-size: 34px; font-weight: 700; font-variant-numeric: tabular-nums; }
  .pulse .big .u { color: var(--ink-2); font-size: 11px; letter-spacing: 0.15em; }
  canvas { display: block; width: 100%; height: 120px; margin-top: 8px; }
  .tip { position: absolute; pointer-events: none; background: var(--surface); border: 1px solid var(--edge);
         padding: 4px 8px; font-size: 12px; border-radius: 4px; display: none; white-space: nowrap; }
  .grid { display: grid; grid-template-columns: 5fr 7fr; gap: 16px; }
  @media (max-width: 760px) { .grid { grid-template-columns: 1fr; } }
  .panel { background: var(--panel); border: 1px solid var(--edge); border-radius: 6px; padding: 16px; min-height: 320px; }
  .panel h2 { font-size: 11px; letter-spacing: 0.2em; text-transform: uppercase; color: var(--ink-3); font-weight: 400; margin-bottom: 12px; }
  .tagrow { display: grid; grid-template-columns: minmax(90px, 45%) 1fr 3.5em; gap: 10px; align-items: center; padding: 3px 0; font-size: 13px; }
  .tagrow .name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .tagrow .bar { height: 6px; border-radius: 3px; background: var(--stream); min-width: 2px; }
  .tagrow .count { text-align: right; color: var(--ink-2); font-variant-numeric: tabular-nums; }
  .burstrow { display: flex; gap: 10px; align-items: baseline; padding: 6px 0; border-bottom: 1px dashed var(--edge); font-size: 13px; }
  .burstrow .mark { color: var(--burst); }
  .burstrow .tag { font-weight: 700; overflow-wrap: anywhere; min-width: 0; }
  .burstrow .meta { color: var(--ink-2); margin-left: auto; font-variant-numeric: tabular-nums; flex-shrink: 0; }
  @media (max-width: 620px) { .pulse .big { position: static; text-align: left; margin-top: 4px; } }
  @media (prefers-reduced-motion: no-preference) {
    .burstrow.fresh { animation: land 1.2s ease-out; }
    @keyframes land { from { background: rgba(206,109,48,.18); } to { background: transparent; } }
  }
  .empty { color: var(--ink-3); padding: 24px 0; }
  footer { color: var(--ink-3); font-size: 11px; margin-top: 20px; letter-spacing: 0.1em; }
</style>
</head>
<body>
<header>
  <div class="wordmark">NEX<span>V</span>M</div>
  <div class="eyebrow">live wire &middot; bsky jetstream</div>
  <div class="status"><div class="dot" id="dot"></div><span id="statustext">connecting&hellip;</span></div>
</header>

<div class="pulse">
  <div class="label">posts / second &middot; last 5 min</div>
  <div class="big"><div class="n" id="rate">&ndash;</div><div class="u">posts/s</div></div>
  <canvas id="spark" aria-label="posts per second, last five minutes"></canvas>
  <div class="tip" id="tip"></div>
</div>

<div class="grid">
  <section class="panel">
    <h2>&sect; top hashtags &middot; 5 min</h2>
    <div id="tags"><div class="empty">waiting for the stream&hellip;</div></div>
  </section>
  <section class="panel">
    <h2>&sect; burst wire</h2>
    <div id="bursts"><div class="empty">no bursts yet &mdash; the wire is quiet.</div></div>
  </section>
</div>

<footer id="foot">nexum &middot; the connections between ingestion, inference, evaluation, and retraining</footer>

<script>
const $ = id => document.getElementById(id);
const canvas = $("spark"), ctx = canvas.getContext("2d"), tip = $("tip");
let snap = null, seenBursts = new Set();

function draw() {
  if (!snap) return;
  const dpr = window.devicePixelRatio || 1;
  const w = canvas.clientWidth, h = canvas.clientHeight;
  canvas.width = w * dpr; canvas.height = h * dpr;
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);
  const rates = snap.rates, max = Math.max(10, ...rates);
  ctx.strokeStyle = "#232B3D"; ctx.lineWidth = 1;
  ctx.beginPath(); ctx.moveTo(0, h - 0.5); ctx.lineTo(w, h - 0.5); ctx.stroke();
  ctx.fillStyle = "#5E6A82"; ctx.font = "10px ui-monospace, monospace";
  ctx.fillText(String(max), 2, 10);
  const step = w / (rates.length - 1);
  ctx.beginPath();
  rates.forEach((v, i) => {
    const x = i * step, y = h - (v / max) * (h - 14);
    i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
  });
  ctx.strokeStyle = "#6E8EE8"; ctx.lineWidth = 2; ctx.stroke();
  ctx.lineTo(w, h); ctx.lineTo(0, h); ctx.closePath();
  ctx.fillStyle = "rgba(110,142,232,0.12)"; ctx.fill();
}

canvas.addEventListener("mousemove", e => {
  if (!snap) return;
  const r = canvas.getBoundingClientRect();
  const i = Math.round((e.clientX - r.left) / r.width * (snap.rates.length - 1));
  const v = snap.rates[i];
  if (v === undefined) return;
  const ago = snap.rates.length - 1 - i;
  tip.style.display = "block";
  tip.style.left = Math.min(e.clientX - r.left + 24, r.width - 120) + "px";
  tip.style.top = "40px";
  tip.textContent = v + " posts/s \\u00b7 " + (ago ? ago + "s ago" : "now");
});
canvas.addEventListener("mouseleave", () => tip.style.display = "none");

function esc(s) { const d = document.createElement("div"); d.textContent = s; return d.innerHTML; }

function setStatus(live, text) {
  $("dot").className = "dot" + (live ? " live" : "");
  $("statustext").textContent = text;
}

function render() {
  $("rate").textContent = snap.rate.toFixed(1);
  const up = Math.max(0, Math.floor(snap.now - snap.started_at));
  setStatus(snap.connected, (snap.connected ? "live" : "waiting for broker") +
    " \\u00b7 up " + Math.floor(up / 3600) + "h" + Math.floor(up % 3600 / 60) + "m" +
    " \\u00b7 " + snap.total.toLocaleString() + " posts");
  if (snap.tags.length) {
    const maxc = snap.tags[0][1];
    $("tags").innerHTML = snap.tags.map(([t, c]) =>
      '<div class="tagrow"><span class="name">#' + esc(t) + '</span>' +
      '<div class="bar" style="width:' + (c / maxc * 100).toFixed(1) + '%"></div>' +
      '<span class="count">' + c + '</span></div>').join("");
  }
  if (snap.bursts.length) {
    $("bursts").innerHTML = snap.bursts.map(b => {
      const key = b.hashtag + b.window_end;
      const fresh = !seenBursts.has(key); seenBursts.add(key);
      const at = b.window_end ? new Date(b.window_end).toISOString().slice(11, 19) : "";
      return '<div class="burstrow' + (fresh ? " fresh" : "") + '">' +
        '<span class="mark">\\u25b2</span><span class="tag">#' + esc(b.hashtag) + '</span>' +
        '<span class="meta">z ' + Number(b.z).toFixed(1) + ' \\u00b7 ' + b.count +
        ' posts \\u00b7 ' + at + ' UTC</span></div>';
    }).join("");
  }
  draw();
}

const es = new EventSource("/events");
let lastMsg = 0;
es.onmessage = e => { lastMsg = Date.now(); snap = JSON.parse(e.data); render(); };
es.onerror = () => setStatus(false, "connection lost \\u00b7 reconnecting\\u2026");
setInterval(() => {
  if (lastMsg && Date.now() - lastMsg > 10000) setStatus(false, "stale \\u00b7 reconnecting\\u2026");
}, 5000);
window.addEventListener("resize", draw);
</script>
</body>
</html>
"""


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = Settings.from_env()
    uvicorn.run(build_app(cfg), host="0.0.0.0", port=cfg.dashboard_port, log_level="warning")


if __name__ == "__main__":
    main()
