from nexum.cursor import CursorStore


def test_roundtrip(tmp_path):
    store = CursorStore(tmp_path / "sub" / "cursor.txt")
    assert store.load() is None
    store.save(1724500000000000)
    assert store.load() == 1724500000000000


def test_garbage_file_returns_none(tmp_path):
    path = tmp_path / "cursor.txt"
    path.write_text("not a number")
    assert CursorStore(path).load() is None
