"""MediaFusion items without behaviorHints.videoSize must not discard the
whole response: the item is kept with an unknown size (None), and a single
malformed item is skipped without affecting the others."""

import pytest

from comet.scrapers.mediafusion import MediaFusionScraper
from comet.scrapers.models import ScrapeRequest


class _Response:
    def __init__(self, payload):
        self._payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self):
        return self._payload


class _Session:
    def __init__(self, payload):
        self._payload = payload

    def get(self, *args, **kwargs):
        return _Response(self._payload)


def _item(info_hash, behavior_hints):
    item = {
        "description": f"📂 Title {info_hash}\n👤 5\n🔗 SomeTracker",
        "infoHash": info_hash.upper(),
        "fileIdx": 1,
        "sources": ["tracker:udp://t"],
    }
    if behavior_hints is not None:
        item["behaviorHints"] = behavior_hints
    return item


REQUEST = ScrapeRequest(
    media_type="movie",
    media_id="tt1234567",
    media_only_id="tt1234567",
    title="Title",
)


async def _scrape(streams):
    scraper = MediaFusionScraper(None, _Session({"streams": streams}), "http://mf")
    return await scraper.scrape(REQUEST)


@pytest.mark.asyncio
async def test_item_without_video_size_kept_with_unknown_size():
    result = await _scrape(
        [
            _item("aaa", {"videoSize": 111}),
            _item("bbb", {}),
            _item("ccc", {"videoSize": 333}),
        ]
    )
    assert [t["infoHash"] for t in result] == ["aaa", "bbb", "ccc"]
    assert [t["size"] for t in result] == [111, None, 333]


@pytest.mark.asyncio
async def test_item_with_null_video_size_kept_with_unknown_size():
    result = await _scrape(
        [_item("aaa", {"videoSize": None}), _item("bbb", {"videoSize": 222})]
    )
    assert [t["infoHash"] for t in result] == ["aaa", "bbb"]
    assert [t["size"] for t in result] == [None, 222]


@pytest.mark.asyncio
async def test_malformed_items_skipped_and_rest_returned():
    no_hash = _item("zzz", {"videoSize": 1})
    del no_hash["infoHash"]
    result = await _scrape(
        [
            _item("aaa", {"videoSize": 111}),
            no_hash,
            _item("nohints", None),
            _item("bbb", {"videoSize": 222}),
        ]
    )
    assert [t["infoHash"] for t in result] == ["aaa", "bbb"]


@pytest.mark.asyncio
async def test_normal_response_unchanged():
    result = await _scrape([_item("aaa", {"videoSize": 111})])
    assert result == [
        {
            "title": "Title aaa",
            "infoHash": "aaa",
            "fileIndex": 1,
            "seeders": 5,
            "size": 111,
            "tracker": "MediaFusion|SomeTracker",
            "sources": ["tracker:udp://t"],
        }
    ]
