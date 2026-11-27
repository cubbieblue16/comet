"""StremThru.get_availability emits one grep-able timing line (log-only change).

The HTTP session is faked, so no network is used. The behaviour tests assert
the (files, unanswered_hashes) result is unchanged; the log tests assert the
"Availability timing" line.
"""

import json

import pytest

from comet.debrid import stremthru
from comet.debrid.stremthru import StremThru

HASH_PACK = "a" * 40
HASH_MISS = "b" * 40

FIELDS = [
    "sid",
    "hashes",
    "chunks",
    "premium",
    "request",
    "http",
    "body",
    "json",
    "bytes",
    "cached",
    "files_total",
    "videos",
    "parse",
    "match",
    "queue",
    "total",
]

CHECK_PAYLOAD = {
    "data": {
        "items": [
            {
                "hash": HASH_PACK,
                "status": "cached",
                "files": [
                    {"index": 0, "name": "Show/Show.S01E01.1080p.mkv", "size": 100},
                    {"index": 1, "name": "Show/Show.S01E02.1080p.mkv", "size": 200},
                    {"index": 2, "name": "Show/Show.S01E03.1080p.mkv", "size": -1},
                    {"index": 3, "name": "Show/Sample.mkv", "size": 5},
                    {"index": 4, "name": "Show/readme.txt", "size": 1},
                ],
            },
            {"hash": HASH_MISS, "status": "queued", "files": []},
        ]
    }
}


class FakeResponse:
    def __init__(self, payload):
        self._body = json.dumps(payload).encode()

    async def read(self):
        return self._body

    async def json(self, *args, **kwargs):
        return json.loads(self._body)


class FakeSession:
    def __init__(self, check_payload=None, fail_check=False):
        self.check_payload = check_payload
        self.fail_check = fail_check
        self.urls = []

    async def get(self, url, headers=None):
        self.urls.append(url)
        if "/magnets/check" in url:
            if self.fail_check:
                raise RuntimeError("boom")
            return FakeResponse(self.check_payload)
        return FakeResponse({"data": {"subscription_status": "premium"}})


class FakeQueue:
    def __init__(self):
        self.added = []

    async def add_torrent_info(self, file_info, media_id=None, **kwargs):
        self.added.append((file_info["title"], media_id))


@pytest.fixture(autouse=True)
def _isolate(monkeypatch):
    stremthru._PREMIUM_CACHE.clear()
    monkeypatch.setattr(stremthru, "get_executor", lambda: None)
    monkeypatch.setattr(stremthru, "torrent_update_queue", FakeQueue())
    yield
    stremthru._PREMIUM_CACHE.clear()


@pytest.fixture
def log_lines():
    from comet.core.logger import logger

    lines = []
    handler_id = logger.add(lambda m: lines.append(m.record["message"]), level=0)
    yield lines
    logger.remove(handler_id)


def _client(session, video_id="tt0386676:8:1"):
    return StremThru(
        session=session,
        video_id=video_id,
        media_only_id="tt0386676",
        token="torbox:secret-key",
        ip="",
    )


async def _run(client, hashes):
    return await client.get_availability(
        hashes, {HASH_PACK: 7}, {HASH_PACK: "trk"}, {}, target_air_date="2005-01-01"
    )


def _timing_lines(lines):
    return [m for m in lines if "Availability timing" in m]


@pytest.mark.asyncio
async def test_availability_result_unchanged_movie_style_request():
    client = _client(FakeSession(CHECK_PAYLOAD), video_id="tt0386676")
    files, unanswered = await _run(client, [HASH_PACK, HASH_MISS])

    assert unanswered == set()
    assert [f["title"] for f in files] == [
        "Show.S01E01.1080p.mkv",
        "Show.S01E02.1080p.mkv",
        "Show.S01E03.1080p.mkv",
    ]
    assert [f["index"] for f in files] == [0, 1, 2]
    assert [f["size"] for f in files] == [100, 200, None]
    assert {f["info_hash"] for f in files} == {HASH_PACK}
    assert [(f["season"], f["episode"]) for f in files] == [(1, 1), (1, 2), (1, 3)]
    assert all(f["seeders"] == 7 and f["tracker"] == "trk" for f in files)
    assert [t for t, _ in stremthru.torrent_update_queue.added] == [
        f["title"] for f in files
    ]


@pytest.mark.asyncio
async def test_availability_result_unchanged_episode_request():
    client = _client(FakeSession(CHECK_PAYLOAD), video_id="tt0386676:1:2")
    files, unanswered = await _run(client, [HASH_PACK, HASH_MISS])

    assert unanswered == set()
    assert [f["title"] for f in files] == ["Show.S01E02.1080p.mkv"]
    assert (files[0]["season"], files[0]["episode"]) == (1, 2)


@pytest.mark.asyncio
async def test_failed_chunk_result_unchanged():
    client = _client(FakeSession(fail_check=True))
    files, unanswered = await _run(client, [HASH_PACK, HASH_MISS])

    assert files == []
    assert unanswered == {HASH_PACK, HASH_MISS}


@pytest.mark.asyncio
async def test_timing_line_emitted_once_with_all_fields(log_lines):
    client = _client(FakeSession(CHECK_PAYLOAD), video_id="tt0386676")
    await _run(client, [HASH_PACK, HASH_MISS])

    found = [m for m in log_lines if "Found 1 cached torrents with 3 valid files" in m]
    assert len(found) == 1
    timing = _timing_lines(log_lines)
    assert len(timing) == 1
    line = timing[0]

    assert line.startswith("torbox: Availability timing sid=tt0386676 ")
    positions = [line.index(f" {f}=") if f != "sid" else line.index("sid=") for f in FIELDS]
    assert positions == sorted(positions)  # documented field order
    assert "hashes=2 chunks=1 " in line
    assert "cached=1 files_total=5 videos=3 " in line
    expected_bytes = len(json.dumps(CHECK_PAYLOAD).encode())
    assert f" bytes={expected_bytes} " in line
    for name in ("premium", "request", "http", "body", "json", "parse", "match", "queue", "total"):
        assert f" {name}=" in line
    # Found line comes first, timing line right after it.
    assert log_lines.index(found[0]) + 1 == log_lines.index(line)
    # No secrets / hashes / filenames in the line.
    assert "secret-key" not in line
    assert HASH_PACK not in line and "Show.S01" not in line


@pytest.mark.asyncio
async def test_timing_line_still_emitted_for_failed_chunk(log_lines):
    client = _client(FakeSession(fail_check=True))
    files, unanswered = await _run(client, [HASH_PACK, HASH_MISS])

    assert files == []
    assert unanswered == {HASH_PACK, HASH_MISS}
    timing = _timing_lines(log_lines)
    assert len(timing) == 1
    for name in FIELDS:
        assert f"{name}=" in timing[0]
    assert "cached=0 files_total=0 videos=0 " in timing[0]
    assert " bytes=0 " in timing[0]
