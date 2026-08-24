import pyarrow.parquet as pq

from nexum.archiver import ParquetBatcher


def make_post(i: int) -> dict:
    return {
        "did": f"did:plc:{i}",
        "rkey": f"rkey{i}",
        "time_us": 1724500000000000 + i,
        "created_at": "2026-08-24T05:00:00.000Z",
        "text": f"post {i}",
        "langs": ["en"],
        "hashtags": ["tag"],
    }


def test_flushes_on_max_events(tmp_path):
    batcher = ParquetBatcher(tmp_path, max_events=3, max_s=9999)
    assert batcher.add(make_post(0)) is None
    assert batcher.add(make_post(1)) is None
    path = batcher.add(make_post(2))
    assert path is not None
    table = pq.read_table(path)
    assert table.num_rows == 3
    assert "date=2024-08-24" in str(path)  # 1724500000000000 us == 2024-08-24 UTC


def test_flushes_on_age(tmp_path):
    clock = [0.0]
    batcher = ParquetBatcher(tmp_path, max_events=9999, max_s=60, now=lambda: clock[0])
    assert batcher.add(make_post(0)) is None
    clock[0] = 61.0
    assert batcher.due()
    path = batcher.add(make_post(1))
    assert path is not None
    assert pq.read_table(path).num_rows == 2


def test_empty_flush_is_noop(tmp_path):
    batcher = ParquetBatcher(tmp_path, max_events=10, max_s=60)
    assert batcher.flush() is None


def test_roundtrip_preserves_fields(tmp_path):
    batcher = ParquetBatcher(tmp_path, max_events=1, max_s=60)
    path = batcher.add(make_post(7))
    assert path is not None
    row = pq.read_table(path).to_pylist()[0]
    assert row["did"] == "did:plc:7"
    assert row["hashtags"] == ["tag"]
