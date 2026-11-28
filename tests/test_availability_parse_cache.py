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


# --- chunked parallel parse -------------------------------------------------

from concurrent.futures import ThreadPoolExecutor  # noqa: E402

from comet.core import execution  # noqa: E402


def _names(n):
    return [f"Show.Name.S{(i // 20) + 1:02d}E{(i % 20) + 1:02d}.1080p.WEB-DL.x264-G{i}.mkv" for i in range(n)]


@pytest.fixture
def pool(monkeypatch):
    """A thread pool standing in for the process pool, plus a record of every
    batch_parse call (size of each chunk)."""
    calls = []

    def spy(filenames):
        calls.append(list(filenames))
        return batch_parse(filenames)

    ex = ThreadPoolExecutor(max_workers=4)
    monkeypatch.setattr(stremthru, "batch_parse", spy)
    monkeypatch.setattr(stremthru, "get_executor", lambda: ex)
    yield calls
    ex.shutdown(wait=True)


@pytest.mark.asyncio
async def test_chunked_parse_matches_single_call_and_keeps_order(monkeypatch, pool):
    names = _names(500)
    monkeypatch.setattr(execution, "max_workers", 1)
    single = await parse_filenames(names)
    assert len(pool) == 1

    stremthru._PARSE_CACHE.clear()
    pool.clear()
    monkeypatch.setattr(execution, "max_workers", 3)
    monkeypatch.setattr(stremthru, "_PARSE_PARALLEL_MIN", 100)
    chunked = await parse_filenames(names)

    assert len(pool) == 3
    # Threads may call in any order; each chunk must be a contiguous slice.
    by_start = sorted(pool, key=lambda chunk: names.index(chunk[0]))
    assert [n for chunk in by_start for n in chunk] == names
    assert max(map(len, pool)) - min(map(len, pool)) <= 1  # balanced
    assert [p.model_dump() for p in chunked] == [p.model_dump() for p in single]
    assert [p.raw_title for p in chunked] == [p.raw_title for p in single]


@pytest.mark.asyncio
async def test_chunked_parse_dedupes_and_fills_cache_in_order(monkeypatch, pool):
    base = _names(300)
    names = base + base[:50] + base[::-1]  # repeats, mixed order
    monkeypatch.setattr(execution, "max_workers", 4)
    monkeypatch.setattr(stremthru, "_PARSE_PARALLEL_MIN", 100)
    out = await parse_filenames(names)
    assert sorted(n for chunk in pool for n in chunk) == sorted(base)  # each once
    assert [p.raw_title for p in out] == [batch_parse([n])[0].raw_title for n in names]
    assert list(stremthru._PARSE_CACHE) == base  # cache insertion order = first seen


@pytest.mark.asyncio
async def test_small_unseen_list_uses_one_call(monkeypatch, pool):
    monkeypatch.setattr(execution, "max_workers", 3)
    monkeypatch.setattr(stremthru, "_PARSE_PARALLEL_MIN", 100)
    await parse_filenames(_names(99))
    assert len(pool) == 1 and len(pool[0]) == 99


@pytest.mark.asyncio
async def test_threshold_counts_unseen_names_only(monkeypatch, pool):
    names = _names(400)
    monkeypatch.setattr(execution, "max_workers", 3)
    monkeypatch.setattr(stremthru, "_PARSE_PARALLEL_MIN", 100)
    await parse_filenames(names[:350])  # warm most of them
    pool.clear()
    await parse_filenames(names)  # only 50 unseen
    assert len(pool) == 1 and len(pool[0]) == 50


@pytest.mark.asyncio
async def test_one_worker_config_uses_one_call(monkeypatch, pool):
    monkeypatch.setattr(execution, "max_workers", 1)
    monkeypatch.setattr(stremthru, "_PARSE_PARALLEL_MIN", 100)
    await parse_filenames(_names(2000))
    assert len(pool) == 1 and len(pool[0]) == 2000


@pytest.mark.asyncio
async def test_unset_workers_or_no_executor_uses_one_call(monkeypatch, pool):
    monkeypatch.setattr(stremthru, "_PARSE_PARALLEL_MIN", 100)
    monkeypatch.setattr(execution, "max_workers", None)
    await parse_filenames(_names(500))
    assert len(pool) == 1
    stremthru._PARSE_CACHE.clear()
    pool.clear()
    monkeypatch.setattr(execution, "max_workers", 3)
    monkeypatch.setattr(stremthru, "get_executor", lambda: None)
    await parse_filenames(_names(500))
    assert len(pool) == 1


@pytest.mark.asyncio
async def test_more_workers_than_names_never_makes_empty_chunks(monkeypatch, pool):
    monkeypatch.setattr(execution, "max_workers", 8)
    monkeypatch.setattr(stremthru, "_PARSE_PARALLEL_MIN", 2)
    await parse_filenames(_names(3))
    assert all(pool) and sorted(len(c) for c in pool) == [1, 1, 1]
