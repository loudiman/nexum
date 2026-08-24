"""Parse Jetstream events into Posts. Pure — no I/O, importable everywhere."""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass

HASHTAG_RE = re.compile(r"#(\w+)")
POST_COLLECTION = "app.bsky.feed.post"
TAG_FACET_TYPE = "app.bsky.richtext.facet#tag"


@dataclass(frozen=True)
class Post:
    did: str
    rkey: str
    time_us: int
    created_at: str
    text: str
    langs: list[str]
    hashtags: list[str]

    def to_dict(self) -> dict:
        return asdict(self)


def extract_hashtags(record: dict) -> list[str]:
    """Union of facet tags, record-level tags, and #text tags — lowercased, deduped, ordered."""
    raw: list[str] = []
    for facet in record.get("facets") or []:
        for feat in facet.get("features") or []:
            if feat.get("$type") == TAG_FACET_TYPE and isinstance(feat.get("tag"), str):
                raw.append(feat["tag"])
    raw += [t for t in record.get("tags") or [] if isinstance(t, str)]
    raw += HASHTAG_RE.findall(record.get("text") or "")
    seen: dict[str, None] = {}
    for tag in raw:
        norm = tag.lstrip("#").lower().strip()
        if norm:
            seen.setdefault(norm, None)
    return list(seen)


def post_from_event(event: dict) -> Post | None:
    """A Post for a post-create commit; None for everything else (deletes, likes, identity...)."""
    if event.get("kind") != "commit":
        return None
    commit = event.get("commit") or {}
    if commit.get("operation") != "create" or commit.get("collection") != POST_COLLECTION:
        return None
    record = commit.get("record") or {}
    return Post(
        did=event.get("did", ""),
        rkey=commit.get("rkey", ""),
        time_us=int(event.get("time_us", 0)),
        created_at=record.get("createdAt", ""),
        text=record.get("text") or "",
        langs=[lang for lang in (record.get("langs") or []) if isinstance(lang, str)],
        hashtags=extract_hashtags(record),
    )
