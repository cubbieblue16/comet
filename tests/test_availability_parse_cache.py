"""The parse cache in StremThru.get_availability must not change any result.

The reference is the previous code path: parse every video file name with
batch_parse in the executor, no cache, no de-duplication. Both paths run on the
same synthetic pack-heavy payload (tests/availability_bench_data.py, about 250
cached torrents and 11k files) for several request shapes and the outputs are
compared field by field, including every ParsedData. No network.
"""

import asyncio
import json
import pickle

import pytest

from comet.debrid import stremthru
from comet.debrid.stremthru import StremThru, batch_parse, parse_filenames

from .availability_bench_data import REQUESTS, build_payload

PAYLOAD = build_payload()
HASHES = [item["hash"] for item in PAYLOAD["data"]["items"]]


class FakeResponse:
    def __init__(self, payload):
        self._body = json.dumps(payload).encode()

    async def read(self):
        return self._body

    async def json(self, *args, **kwargs):
        return json.loads(self._body)


class FakeSession:
    async def get(self, url, headers=None):
        if "/magnets/check" in url:
            return FakeResponse(PAYLOAD)
        return FakeResponse({"data": {"subscription_status": "premium"}})


class FakeQueue:
    def __init__(self):
        self.added = []

    async def add_torrent_info(self, file_info, media_id=None, **kwargs):
        self.added.append((file_info["info_hash"], file_info["title"], media_id))


async def _reference_parse(filenames):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, batch_parse, filenames)


@pytest.fixture(autouse=True)
def _isolate(monkeypatch):
    stremthru._PREMIUM_CACHE.clear()
    stremthru._PARSE_CACHE.clear()
    monkeypatch.setattr(stremthru, "get_executor", lambda: None)
    yield
    stremthru._PREMIUM_CACHE.clear()
    stremthru._PARSE_CACHE.clear()


async def _run(monkeypatch, request, parse_impl=None):
    _, video_id, media_id, air_date = request
    queue = FakeQueue()
    monkeypatch.setattr(stremthru, "torrent_update_queue", queue)
    monkeypatch.setattr(stremthru, "parse_filenames", parse_impl or parse_filenames)
    client = StremThru(
        session=FakeSession(),
        video_id=video_id,
        media_only_id=media_id,
        token="torbox:k",
        ip="",
    )
    files, unanswered = await client.get_availability(
        HASHES, {}, {}, {}, target_air_date=air_date
    )
    return files, unanswered, queue.added


def _plain(files):
    return [
        {k: (v.model_dump() if k == "parsed" else v) for k, v in f.items()}
        for f in files
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("request_shape", REQUESTS, ids=[r[0] for r in REQUESTS])
async def test_cached_parse_matches_uncached_reference(monkeypatch, request_shape):
    ref_files, ref_unanswered, ref_queue = await _run(
        monkeypatch, request_shape, parse_impl=_reference_parse
    )

    cold = await _run(monkeypatch, request_shape)  # empty cache
    warm = await _run(monkeypatch, request_shape)  # every name cached

    for new_files, new_unanswered, new_queue in (cold, warm):
        assert new_unanswered == ref_unanswered
        assert new_queue == ref_queue
        assert [(f["info_hash"], f["index"], f["title"]) for f in new_files] == [
            (f["info_hash"], f["index"], f["title"]) for f in ref_files
        ]
        assert _plain(new_files) == _plain(ref_files)
        assert [f["parsed"] == r["parsed"] for f, r in zip(new_files, ref_files)] == [
            True
        ] * len(ref_files)


@pytest.mark.asyncio
async def test_request_shapes_actually_exercise_the_filter(monkeypatch):
    counts = {}
    for shape in REQUESTS:
        files, _, _ = await _run(monkeypatch, shape)
        counts[shape[0]] = len(files)
    assert counts["movie"] > 1000  # no episode scope: every video file kept
    for name in ("series-episode", "series-later-season", "date-naming"):
        assert 0 < counts[name] < 300
    assert counts["series-no-episode-match"] == 0
    # The two series shapes select different files.
    assert counts["series-episode"] != counts["movie"]


@pytest.mark.asyncio
async def test_parse_filenames_returns_independent_objects():
    names = ["Show.S01E01.1080p.mkv", "Show.S01E01.1080p.mkv", "Show.S01E02.mkv"]
    first = await stremthru.parse_filenames(names)
    assert first[0] is not first[1]
    assert first == batch_parse(names)

    first[0].languages.append("zz")
    first[1].seasons.append(99)
    second = await stremthru.parse_filenames(names)  # served from the cache
    assert second == batch_parse(names)
    assert "zz" not in second[0].languages and 99 not in second[1].seasons


@pytest.mark.asyncio
async def test_parse_cache_is_bounded_lru(monkeypatch):
    monkeypatch.setattr(stremthru, "_PARSE_CACHE_MAX", 3)
    names = [f"Show.S01E{i:02d}.mkv" for i in range(1, 6)]
    out = await stremthru.parse_filenames(names)  # larger than the cache
    assert out == batch_parse(names)
    assert list(stremthru._PARSE_CACHE) == names[-3:]

    await stremthru.parse_filenames([names[-3]])  # touch: now most recent
    await stremthru.parse_filenames(["Show.S02E01.mkv"])
    assert names[-3] in stremthru._PARSE_CACHE
    assert names[-2] not in stremthru._PARSE_CACHE
    assert len(stremthru._PARSE_CACHE) == 3


@pytest.mark.asyncio
async def test_parse_filenames_empty_and_cached_names_skip_the_executor(monkeypatch):
    calls = []

    def spy(filenames):
        calls.append(list(filenames))
        return batch_parse(filenames)

    monkeypatch.setattr(stremthru, "batch_parse", spy)
    assert await stremthru.parse_filenames([]) == []
    assert calls == []

    await stremthru.parse_filenames(["A.S01E01.mkv", "B.S01E01.mkv", "A.S01E01.mkv"])
    assert calls == [["A.S01E01.mkv", "B.S01E01.mkv"]]  # de-duplicated, in order
    await stremthru.parse_filenames(["B.S01E01.mkv", "C.S01E01.mkv"])
    assert calls[1] == ["C.S01E01.mkv"]  # only the new name is parsed
