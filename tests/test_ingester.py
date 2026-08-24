from nexum.config import Settings
from nexum.ingester import Ingester, build_url


def make_ingester(tmp_path):
    # Producer connects lazily, so no broker is needed to construct one
    return Ingester(Settings(cursor_file=tmp_path / "cursor.txt"))


def test_safe_cursor_holds_back_while_in_flight(tmp_path):
    ing = make_ingester(tmp_path)
    ing.cursor_us = 1_000_000
    ing.produced, ing.acked = 3, 1
    ing.acked_us = 500_000
    # in flight -> only the acked watermark is safe, never the consumed cursor
    assert ing.safe_cursor() == 500_000


def test_safe_cursor_none_when_nothing_acked_yet(tmp_path):
    ing = make_ingester(tmp_path)
    ing.cursor_us = 1_000_000
    ing.produced, ing.acked = 2, 0
    assert ing.safe_cursor() is None


def test_safe_cursor_is_consumed_cursor_when_fully_delivered(tmp_path):
    ing = make_ingester(tmp_path)
    ing.cursor_us = 1_000_000
    ing.produced, ing.acked = 5, 5
    ing.acked_us = 900_000
    # all delivered -> skipped (non-post) events may advance the cursor past acks
    assert ing.safe_cursor() == 1_000_000


def test_delivery_ack_advances_watermark(tmp_path):
    ing = make_ingester(tmp_path)
    ing._on_delivery(None, 42)
    ing._on_delivery(None, 40)  # late/out-of-order ack never regresses the watermark
    assert ing.acked == 2
    assert ing.acked_us == 42
    assert not ing.failed
    ing._on_delivery("some error", 50)
    assert ing.failed


def test_build_url_rewinds_cursor(tmp_path):
    cfg = Settings(cursor_file=tmp_path / "c.txt")
    url = build_url(cfg, 10_000_000)
    assert url.endswith(f"&cursor={10_000_000 - cfg.cursor_rewind_s * 1_000_000}")
    assert "wantedCollections=app.bsky.feed.post" in url
    assert "cursor" not in build_url(cfg, None)
