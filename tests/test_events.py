from nexum.events import extract_hashtags, post_from_event

SAMPLE = {
    "did": "did:plc:abc123",
    "time_us": 1724500000000000,
    "kind": "commit",
    "commit": {
        "rev": "3kx",
        "operation": "create",
        "collection": "app.bsky.feed.post",
        "rkey": "3kxrkey",
        "record": {
            "$type": "app.bsky.feed.post",
            "createdAt": "2026-08-24T05:00:00.000Z",
            "text": "hello #World check this",
            "langs": ["en"],
            "facets": [{"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "world"}]}],
        },
        "cid": "bafy",
    },
}


def test_parses_post_create():
    post = post_from_event(SAMPLE)
    assert post is not None
    assert post.did == "did:plc:abc123"
    assert post.rkey == "3kxrkey"
    assert post.time_us == 1724500000000000
    assert post.langs == ["en"]
    # facet "world" and text "#World" dedupe to one normalized tag
    assert post.hashtags == ["world"]


def test_skips_non_commit():
    assert post_from_event({"kind": "identity", "did": "did:plc:x"}) is None
    assert post_from_event({"kind": "account", "did": "did:plc:x"}) is None


def test_skips_deletes_and_other_collections():
    delete = {
        "kind": "commit",
        "commit": {"operation": "delete", "collection": "app.bsky.feed.post"},
    }
    like = {
        "kind": "commit",
        "commit": {"operation": "create", "collection": "app.bsky.feed.like", "record": {}},
    }
    assert post_from_event(delete) is None
    assert post_from_event(like) is None


def test_extract_hashtags_union_and_order():
    record = {
        "text": "#b and #a again #b",
        "tags": ["c"],
        "facets": [{"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "A"}]}],
    }
    assert extract_hashtags(record) == ["a", "c", "b"]


def test_extract_hashtags_empty_and_malformed():
    assert extract_hashtags({}) == []
    assert extract_hashtags({"text": "no tags here", "facets": [{"features": [{}]}]}) == []
