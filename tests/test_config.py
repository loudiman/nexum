from pathlib import Path

from nexum.config import Settings


def test_defaults():
    cfg = Settings()
    assert cfg.broker == "localhost:19092"
    assert cfg.z_threshold == 3.0


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("NEXUM_BROKER", "vps:9092")
    monkeypatch.setenv("NEXUM_Z_THRESHOLD", "4.5")
    monkeypatch.setenv("NEXUM_MIN_COUNT", "25")
    monkeypatch.setenv("NEXUM_PARQUET_DIR", "/srv/parquet")
    cfg = Settings.from_env()
    assert cfg.broker == "vps:9092"
    assert cfg.z_threshold == 4.5
    assert cfg.min_count == 25
    assert cfg.parquet_dir == Path("/srv/parquet")
