"""Discord webhook alerts. No webhook configured -> log only."""

from __future__ import annotations

import json
import logging
import urllib.request

log = logging.getLogger(__name__)


def send_discord(webhook_url: str, content: str) -> None:
    if not webhook_url:
        log.info("ALERT (no webhook configured): %s", content)
        return
    req = urllib.request.Request(
        webhook_url,
        data=json.dumps({"content": content}).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        urllib.request.urlopen(req, timeout=5)
    except OSError as exc:
        log.warning("discord alert failed: %s", exc)
