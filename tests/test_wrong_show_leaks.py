"""Wrong-show entries in series results (Breaking Bad S01E01 on the live box).

Part 1, reproductions (real gate and orchestration code, fake Cinemeta):
  leak 1: torrent-level "The Bad Guys Breaking In" rows kept by the gate on a
          cold first request. Proven mechanism: the per-request lookup cap
          (MAX_LOOKUPS = 30) is spent by the batches of the scrapers that
          answer first, then a later batch gets no lookup and is kept.
  leak 2: a cached row whose stored name is "Talking Bad S01E01 ..." but whose
          stored parsed title is "Breaking Bad" (the torrents upsert key
          collapses several S01E01 files of one pack into one row; title is
          last-wins, parsed_json keeps the longer string), kept because the
          gate reads only parsed_title.
Part 2, the fixes: tests below that name a setting turn it off to pin the old
behaviour and on to show the fix.
"""

import asyncio
import time
from types import SimpleNamespace

import orjson
import pytest
from RTN import parse

from comet.core.models import settings
from comet.services import identity
from comet.services.identity import IdentityGate

BB = "tt0903747"
BAD_GUYS = "tt30444418"
TALKING_BAD = "tt3115468"
BED = "tt9000001"
WRITERS = "tt9000002"

CATALOG = {
    "The Bad Guys Breaking In": [(BAD_GUYS, "The Bad Guys Breaking In")],
    "Talking Bad": [(TALKING_BAD, "Talking Bad")],
    "Breaking Bed": [(BED, "Breaking Bed")],
    "The Writers Room": [(WRITERS, "The Writers Room")],
}


class Catalog:
    def __init__(self, table=None, delay=0.0, fail=False):
        # Cinemeta search is case-insensitive
        self.table = {k.lower(): v for k, v in (CATALOG if table is None else table).items()}
        self.delay = delay
        self.fail = fail
        self.calls = []

    async def __call__(self, title):
        self.calls.append(title)
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail:
            raise RuntimeError("cinemeta down")
        return self.table.get(title.lower(), [])


def run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    identity.reset_state()
    monkeypatch.setattr(settings, "IDENTITY_GATE_ENABLED", True)
    monkeypatch.setattr(settings, "IDENTITY_GATE_MAX_LOOKUPS", 100)
    monkeypatch.setattr(settings, "IDENTITY_GATE_RELEVANCE_FIRST", True)
    monkeypatch.setattr(settings, "IDENTITY_GATE_TITLE_HEAD", True)
    monkeypatch.setattr(settings, "IDENTITY_GATE_FILES", True)
    monkeypatch.setattr(settings, "SKIP_EXTRA_FILES", True)
    yield
    identity.reset_state()


def use(monkeypatch, catalog):
    monkeypatch.setattr(identity, "_fetch_cinemeta", catalog)
    return catalog


def item(name, h=None, parsed_title=None):
    parsed = parse(name)
    if parsed_title is not None:
        parsed.parsed_title = parsed_title
    return {"infoHash": h or name, "title": name, "parsed": parsed}


def bb_gate(**kw):
    return IdentityGate("Breaking Bad", {}, BB, "series", **kw)


def manager():
    from comet.services.orchestration import TorrentManager

    return TorrentManager(
        media_type="series",
        media_full_id=f"{BB}:1:1",
        media_only_id=BB,
        title="Breaking Bad",
        year=2008,
        year_end=2013,
        season=1,
        episode=1,
        aliases={},
        remove_adult_content=False,
    )


def passthrough_worker(monkeypatch):
    from comet.services import orchestration

    def fake_worker(torrents, *a):
        return [
            {
                "infoHash": t["infoHash"],
                "title": t["title"],
                "parsed": SimpleNamespace(parsed_title=t["pt"]),
            }
            for t in torrents
        ]

    monkeypatch.setattr(orchestration, "filter_worker", fake_worker)


# ---------------------------------------------------------------------------
# Leak 1: the shared per-request lookup cap is spent by earlier scraper batches
# ---------------------------------------------------------------------------


def _first_request(tm, junk=40):
    """Scraper batches in the order they answered live: big batches of mostly
    unrelated titles first, the DMM/Zilean batch with the near-name last."""
    big = [
        {"infoHash": f"j{i}", "title": f"Junk Show {i} S01E01.mkv", "pt": f"Junk Show {i}"}
        for i in range(junk)
    ]
    late = [
        {
            "infoHash": f"bg{i}",
            "title": "The Bad Guys Breaking In S01E01 1080p WEB h264-DOLORES",
            "pt": "The Bad Guys Breaking In",
        }
        for i in range(3)
    ]
    run(tm.filter_manager("Torrentio", big))
    run(tm.filter_manager("Zilean", late))


def test_leak1_reproduced_cap_spent_by_earlier_batches(monkeypatch):
    """LEAK 1 reproduction: with the old cap of 30 the late batch gets no
    lookup and the three near-name rows are kept (silently)."""
    monkeypatch.setattr(settings, "IDENTITY_GATE_MAX_LOOKUPS", 30)
    monkeypatch.setattr(settings, "IDENTITY_GATE_RELEVANCE_FIRST", False)
    cat = use(monkeypatch, Catalog())
    passthrough_worker(monkeypatch)
    tm = manager()
    _first_request(tm)
    assert len(cat.calls) == 30 and "The Bad Guys Breaking In" not in cat.calls
    assert sum(t["infoHash"].startswith("bg") for t in tm.ready_to_cache) == 3


def test_leak1_fixed_late_batch_is_looked_up_and_rejected(monkeypatch):
    cat = use(monkeypatch, Catalog())
    passthrough_worker(monkeypatch)
    tm = manager()
    _first_request(tm)
    assert "The Bad Guys Breaking In" in cat.calls
    assert not any(t["infoHash"].startswith("bg") for t in tm.ready_to_cache)
    assert sum(t["infoHash"].startswith("j") for t in tm.ready_to_cache) == 40


def test_leak1_relevant_titles_are_looked_up_before_unrelated_ones(monkeypatch):
    # cap smaller than the number of titles: near-name titles go first even
    # when an unrelated title has more rows
    cat = use(monkeypatch, Catalog())
    items = [item(f"Junk Show {i} S01E01.mkv", h=f"a{i}") for i in range(10)]
    items += [item(f"Junk Show {i} S01E01.mkv", h=f"b{i}") for i in range(10)]
    items.append(item("The Bad Guys Breaking In S01E01 1080p WEB", h="bg"))
    out = run(bb_gate(max_lookups=5).filter(items))
    assert "The Bad Guys Breaking In" in cat.calls
    assert all(i["infoHash"] != "bg" for i in out)

    identity.reset_state()
    monkeypatch.setattr(settings, "IDENTITY_GATE_RELEVANCE_FIRST", False)
    cat = use(monkeypatch, Catalog())
    out = run(bb_gate(max_lookups=5).filter(items))
    assert "The Bad Guys Breaking In" not in cat.calls  # old order starves it


def test_leak1_slow_lookups_keep_rows_and_say_so(monkeypatch, caplog):
    """Budget candidate: slow Cinemeta spends the shared budget, the late batch
    is kept (fail open stays) and the skipped lookups are now logged."""
    use(monkeypatch, Catalog(delay=0.3))
    lines = []
    from comet.core.logger import logger

    hid = logger.add(lambda m: lines.append(m.record["message"]), level=0)
    try:
        g = bb_gate(budget=0.2, lookup_timeout=2.5)
        t0 = time.monotonic()
        out = run(g.filter([item("The Bad Guys Breaking In S01E01 1080p WEB")]))
        assert len(out) == 1  # unfinished lookup: kept
        assert time.monotonic() - t0 < 0.6
        out = run(g.filter([item("Talking Bad S01E01 HDTV x264-2HD.mp4", h="x")]))
        assert len(out) == 1  # budget spent: kept, no lookup
    finally:
        logger.remove(hid)
    assert any("Identity gate" in m and "not looked up" in m for m in lines)


def test_leak1_failing_catalog_keeps_everything(monkeypatch):
    cat = use(monkeypatch, Catalog(fail=True))
    out = run(bb_gate().filter([item("The Bad Guys Breaking In S01E01 1080p WEB")]))
    assert len(out) == 1
    # failures are not cached: next gate retries
    run(bb_gate().filter([item("The Bad Guys Breaking In S01E01 1080p WEB")]))
    assert len(cat.calls) == 2


def test_default_cap_comes_from_setting(monkeypatch):
    assert bb_gate().max_lookups == 100
    monkeypatch.setattr(settings, "IDENTITY_GATE_MAX_LOOKUPS", 30)
    assert bb_gate().max_lookups == 30
    assert bb_gate(max_lookups=7).max_lookups == 7


# ---------------------------------------------------------------------------
# Leak 2: stored title and stored parsed title come from different files
# ---------------------------------------------------------------------------

TALKING_FILE = "Talking Bad S01E01 HDTV x264-2HD_rvarun7777.mp4"
BB_FILE = "Breaking Bad-S01E01 720p BluRay nHD_rvarun7777.mkv"


def _mismatched_row():
    parsed = parse(BB_FILE)
    assert parsed.parsed_title == "Breaking Bad"
    return {
        "info_hash": "90814aa3",
        "file_index": 277,
        "title": TALKING_FILE,
        "seeders": 1,
        "size": 1,
        "tracker": "StremThru",
        "sources_json": "[]",
        "parsed_json": orjson.dumps(parsed.model_dump()).decode(),
        "episode": 1,
        "updated_at": 1,
    }


def _read_cache(monkeypatch):
    tm = manager()

    async def fake_fetch(self, media_id):
        return [_mismatched_row()]

    monkeypatch.setattr(type(tm), "_fetch_cached_rows", fake_fetch)
    run(tm.get_cached_torrents())
    return tm


def test_leak2_reproduced_title_head_ignored(monkeypatch):
    """LEAK 2 reproduction: parsed title says Breaking Bad, the stored name says
    Talking Bad. The gate reads only parsed_title: kept."""
    monkeypatch.setattr(settings, "IDENTITY_GATE_TITLE_HEAD", False)
    use(monkeypatch, Catalog())
    tm = _read_cache(monkeypatch)
    assert list(tm.torrents) == ["90814aa3"]


def test_leak2_fixed_cache_read_drops_it(monkeypatch):
    cat = use(monkeypatch, Catalog())
    tm = _read_cache(monkeypatch)
    assert list(tm.torrents) == []
    assert "talking bad" in [c.lower() for c in cat.calls]


def test_leak2_head_challenge_is_fail_open(monkeypatch):
    use(monkeypatch, Catalog(fail=True))
    tm = _read_cache(monkeypatch)
    assert list(tm.torrents) == ["90814aa3"]


@pytest.mark.parametrize(
    "name",
    [
        "Breaking.Bad.S01E01.Pilot.1080p.BluRay.x264-DEMAND",
        "Breaking Bad - S01E01 - Pilot (2008) 720p WEB-DL",
        "Breaking Bad Season 1 Complete 1080p",  # head "breaking bad"
        "www.torrentsite.org - Breaking Bad S01E01 720p",  # site prefix: no catalog hit
        "Breaking Bad 4K S01E01 2160p",  # no catalog hit
    ],
)
def test_head_challenge_keeps_real_releases(monkeypatch, name):
    use(monkeypatch, Catalog())
    out = run(bb_gate().filter([item(name)]))
    assert len(out) == 1


def test_head_challenge_needs_a_shared_word(monkeypatch):
    # parsed title right, head shares no word with the show: not our business
    cat = use(monkeypatch, Catalog({"Pilot": [("tt1", "Pilot")]}))
    out = run(bb_gate().filter([item("Pilot S01E01 720p", parsed_title="Breaking Bad")]))
    assert len(out) == 1 and cat.calls == []


# ---------------------------------------------------------------------------
# File-level gate (live-scrape path: debrid file names)
# ---------------------------------------------------------------------------


def test_file_gate_drops_other_show_file_keeps_nameless_and_real(monkeypatch):
    use(monkeypatch, Catalog())
    files = [
        item("The.Bad.Guys.Breaking.In.2025.S01E01.1080p.NF.WEB-DL.mkv", h="a"),
        item(TALKING_FILE, h="b"),
        item("S01E01.mkv", h="c"),
        item("Breaking.Bad.S01E01.Pilot.MULTi.1080p.BluRay.DDP5.1.x264-Ralf.mkv", h="d"),
        item("Breaking Bad s01e01.mkv", h="e"),
        item("01 - Pilot.mkv", h="f"),
    ]
    out = run(bb_gate().filter_files(files))
    assert [f["infoHash"] for f in out] == ["c", "d", "e", "f"]


def test_file_gate_fail_open_and_switch(monkeypatch):
    files = [item(TALKING_FILE, h="b")]
    use(monkeypatch, Catalog(fail=True))
    assert len(run(bb_gate().filter_files(files))) == 1
    use(monkeypatch, Catalog())
    monkeypatch.setattr(settings, "IDENTITY_GATE_FILES", False)
    assert len(run(bb_gate().filter_files(files))) == 1


def test_file_gate_has_its_own_budget_of_two_seconds(monkeypatch):
    assert bb_gate().file_budget == 2.0
    cat = use(monkeypatch, Catalog(delay=0.5))
    g = bb_gate(file_budget=0.2)
    # the torrent-level meter is untouched by file lookups and vice versa
    t0 = time.monotonic()
    out = run(g.filter_files([item(TALKING_FILE, h="b")]))
    assert len(out) == 1 and time.monotonic() - t0 < 0.6
    assert g.spent == 0.0 and g.file_spent > 0.0


def test_file_gate_shares_the_cache_with_the_torrent_gate(monkeypatch):
    cat = use(monkeypatch, Catalog())
    run(bb_gate().filter([item("Talking Bad S01E01 HDTV x264-2HD.mp4", h="t")]))
    n = len(cat.calls)
    assert run(bb_gate().filter_files([item(TALKING_FILE, h="b")])) == []
    assert len(cat.calls) == n  # head "talking bad" already cached


# ---------------------------------------------------------------------------
# Extras
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name",
    [
        "Breaking Bad - S01E01 Deleted Scene - Walt's Birthday Speech.m4v",
        "Breaking.Bad.S01E01.Deleted.Scenes.mkv",
        "Breaking Bad S01E01 Featurette.mkv",
        "Breaking.Bad.S01E01.Behind.The.Scenes.mkv",
        "Breaking Bad S01E01 Gag Reel.mp4",
        "Breaking Bad S01E01 Bloopers.mkv",
        "Breaking_Bad_S01E01_Blooper.mkv",
        "Breaking Bad S01E01 GagReel.mkv",
    ],
)
def test_extras_detected(name):
    assert identity.is_extra_file(name) is True


@pytest.mark.parametrize(
    "name",
    [
        "Breaking.Bad.S01E01.Pilot.1080p.BluRay.x264-DEMAND.mkv",
        "Breaking Bad - S01E02 - Cat's in the Bag.mkv",
        "Breaking Bad S01E01 Bluray Deletedscenes-less.mkv".replace("Deletedscenes-less", "Cut"),
        "Scenes From a Marriage S01E01.mkv",
        "The.Scene.S01E01.mkv",
        "Reel Time S01E01.mkv",
        "Bloop.S01E01.mkv",
        "Behind.Her.Eyes.S01E01.mkv",
        "Making.of.Breaking.Bad.S01E01.mkv",
        "",
        None,
    ],
)
def test_real_names_are_not_extras(name):
    assert identity.is_extra_file(name) is False


# ---------------------------------------------------------------------------
# The 16 titles from the investigation (keep 1-10, drop 11-16)
# ---------------------------------------------------------------------------

KEEP = [
    "Breaking.Bad.S01E01.Pilot.1080p.BluRay.x264-DEMAND",
    "Breaking Bad - S01E01 - Pilot (2008) 720p WEB-DL",
    "[Group] Breaking Bad S01E01 1080p HEVC",
    "Breaking.Bad.S01.COMPLETE.1080p.BluRay.x265-RARBG",
    "Breaking.Bad.S01-S05.COMPLETE.2160p",
    "Breaking Bad (2008) Complete Series 1080p",
    "Во все тяжкие / Breaking Bad [01x01 из 07] (2008) WEB-DL 1080p",
    "Breaking.Bad.2008.INTEGRALE.MULTI.VFF.2160p",
    "Breaking.Bad.S01E01.Pilot.MULTi.1080p.BluRay.DDP5.1.x264-Ralf.mkv",
    "Breaking Bad s01e01",
]
DROP = [
    "The.Bad.Guys.Breaking.In.2025.S01E01.1080p.NF.WEB-DL",
    "The Bad Guys Breaking In S01E01 1080p WEB h264-DOLORES",
    "Talking Bad S01E01 HDTV x264-2HD",
    "Breaking.Bed.S01e01.Ita.Eng.Spa.1080p",
    "The.Writers.Room.S01E01.Breaking.Bad.WEB-DL",
    "Breaking Bad - S01E01 Deleted Scene - Walt's Birthday Speech.m4v",
]


def _survives(name):
    """Torrent-level gate, file-level gate and the extras rule, in that order."""
    if identity.is_extra_file(name):
        return False
    g = IdentityGate("Breaking Bad", {"ru": ["Во все тяжкие"]}, BB, "series")
    it = item(name)
    return bool(run(g.filter([it]))) and bool(run(g.filter_files([it])))


def test_sixteen_titles(monkeypatch):
    use(monkeypatch, Catalog())
    kept = {n: _survives(n) for n in KEEP + DROP}
    assert [n for n in KEEP if not kept[n]] == []
    assert [n for n in DROP if kept[n]] == []


# ---------------------------------------------------------------------------
# Wiring: the gate reaches the debrid layer, extras never become the file
# ---------------------------------------------------------------------------


def test_manager_publishes_its_gate_to_the_debrid_layer(monkeypatch):
    """The debrid layer (outside TorrentManager's call chain) finds the request's
    gate through a ContextVar set at construction and at each entry point."""

    async def scenario():
        tm = manager()
        assert identity.current_gate.get() is tm.identity_gate
        identity.current_gate.set(None)

        async def no_rows(self, media_id):
            return []

        monkeypatch.setattr(type(tm), "_fetch_cached_rows", no_rows)
        await tm.get_cached_torrents()
        assert identity.current_gate.get() is tm.identity_gate

        identity.current_gate.set(None)
        from comet.services import orchestration

        async def no_scrape(request):
            return
            yield  # pragma: no cover

        monkeypatch.setattr(orchestration.scraper_manager, "scrape_all", no_scrape)
        monkeypatch.setattr(orchestration, "schedule_background_write", lambda c, name=None: c.close())
        await tm.scrape_torrents()
        assert identity.current_gate.get() is tm.identity_gate

    asyncio.run(scenario())


@pytest.mark.asyncio
async def test_debrid_rewrite_skips_other_show_and_extras(monkeypatch):
    from comet.services import debrid as debrid_module
    from comet.services import debrid_cache as debrid_cache_module
    from comet.services.debrid import DebridService

    use(monkeypatch, Catalog())
    gate = bb_gate()
    token = identity.current_gate.set(gate)

    def f(index, title):
        return {
            "info_hash": "aaa",
            "index": index,
            "title": title,
            "size": 100 + index,
            "season": 1,
            "episode": 1,
            "parsed": parse(title),
        }

    avail = [
        f(1, "Breaking Bad S01E01 Pilot 720p.mkv"),
        f(2, TALKING_FILE),
        f(3, "Breaking Bad - S01E01 Deleted Scene - Walt's Birthday Speech.m4v"),
    ]

    async def fake_retrieve(*args, **kwargs):
        return list(avail), set()

    captured = {}

    async def fake_cache_availability(
        service, availability, *, queried_info_hashes=None, season=None, episode=None
    ):
        captured["titles"] = [a["title"] for a in availability]

    monkeypatch.setattr(debrid_module, "retrieve_debrid_availability", fake_retrieve)
    monkeypatch.setattr(debrid_cache_module, "cache_availability", fake_cache_availability)
    torrents = {"aaa": {"title": "Breaking Bad S01 pack", "fileIndex": None, "parsed": None, "size": 1}}
    try:
        cached = await DebridService("torbox", "k", "1.2.3.4").get_and_cache_availability(
            None, ["aaa"], {}, {}, {}, torrents, f"{BB}:1:1", BB, 1, 1
        )
        await asyncio.sleep(0)
    finally:
        identity.current_gate.reset(token)

    assert cached == {"aaa"}
    assert torrents["aaa"]["title"] == "Breaking Bad S01E01 Pilot 720p.mkv"
    assert torrents["aaa"]["fileIndex"] == 1
    assert captured["titles"] == ["Breaking Bad S01E01 Pilot 720p.mkv"]


@pytest.mark.asyncio
async def test_debrid_rewrite_unchanged_without_gate_or_switches(monkeypatch):
    from comet.services import debrid as debrid_module
    from comet.services import debrid_cache as debrid_cache_module
    from comet.services.debrid import DebridService

    use(monkeypatch, Catalog())
    monkeypatch.setattr(settings, "IDENTITY_GATE_FILES", False)
    monkeypatch.setattr(settings, "SKIP_EXTRA_FILES", False)
    token = identity.current_gate.set(bb_gate())
    avail = [
        {
            "info_hash": "aaa", "index": 2, "title": TALKING_FILE, "size": 5,
            "season": 1, "episode": 1, "parsed": parse(TALKING_FILE),
        }
    ]

    async def fake_retrieve(*args, **kwargs):
        return list(avail), set()

    async def fake_cache_availability(*a, **kw):
        pass

    monkeypatch.setattr(debrid_module, "retrieve_debrid_availability", fake_retrieve)
    monkeypatch.setattr(debrid_cache_module, "cache_availability", fake_cache_availability)
    torrents = {"aaa": {"title": "pack", "fileIndex": None, "parsed": None, "size": 1}}
    try:
        await DebridService("torbox", "k", "1.2.3.4").get_and_cache_availability(
            None, ["aaa"], {}, {}, {}, torrents, f"{BB}:1:1", BB, 1, 1
        )
    finally:
        identity.current_gate.reset(token)
    assert torrents["aaa"]["title"] == TALKING_FILE


PACK_PAYLOAD = {
    "data": {
        "items": [
            {
                "hash": "a" * 40,
                "status": "cached",
                "files": [
                    {"index": 0, "name": "Pack/Breaking.Bad.S01E01.Pilot.720p.mkv", "size": 900},
                    {"index": 1, "name": "Pack/Talking.Bad.S01E01.HDTV.x264-2HD.mp4", "size": 800},
                    {"index": 2, "name": "Pack/Breaking.Bad.S01E01.Deleted.Scene.Walts.Birthday.m4v", "size": 700},
                    {"index": 3, "name": "Pack/Breaking.Bad.S01E02.Cats.in.the.Bag.mkv", "size": 900},
                ],
            }
        ]
    }
}


class _Resp:
    def __init__(self, payload):
        import json

        self._b = json.dumps(payload).encode()

    async def read(self):
        return self._b

    async def json(self, *a, **k):
        import json

        return json.loads(self._b)


class _Session:
    async def get(self, url, headers=None):
        if "/magnets/check" in url:
            return _Resp(PACK_PAYLOAD)
        return _Resp({"data": {"subscription_status": "premium"}})


class _Queue:
    def __init__(self):
        self.added = []

    async def add_torrent_info(self, file_info, media_id=None, **kwargs):
        self.added.append(file_info["title"])


async def _stremthru_run(monkeypatch, video_id=f"{BB}:1:1"):
    from comet.debrid import stremthru

    stremthru._PREMIUM_CACHE.clear()
    stremthru._PARSE_CACHE.clear()
    monkeypatch.setattr(stremthru, "get_executor", lambda: None)
    q = _Queue()
    monkeypatch.setattr(stremthru, "torrent_update_queue", q)
    client = stremthru.StremThru(
        session=_Session(), video_id=video_id, media_only_id=BB, token="torbox:k", ip=""
    )
    files, _ = await client.get_availability(["a" * 40], {}, {}, {}, target_air_date="2008-01-20")
    return [f["title"] for f in files], q.added


@pytest.mark.asyncio
async def test_stremthru_files_gated_before_queue_write(monkeypatch):
    use(monkeypatch, Catalog())
    token = identity.current_gate.set(bb_gate())
    try:
        files, queued = await _stremthru_run(monkeypatch)
    finally:
        identity.current_gate.reset(token)
    assert files == ["Breaking.Bad.S01E01.Pilot.720p.mkv"]
    assert queued == ["Breaking.Bad.S01E01.Pilot.720p.mkv"]


@pytest.mark.asyncio
async def test_stremthru_old_behaviour_with_switches_off(monkeypatch):
    use(monkeypatch, Catalog())
    monkeypatch.setattr(settings, "IDENTITY_GATE_FILES", False)
    monkeypatch.setattr(settings, "SKIP_EXTRA_FILES", False)
    token = identity.current_gate.set(bb_gate())
    try:
        files, queued = await _stremthru_run(monkeypatch)
    finally:
        identity.current_gate.reset(token)
    assert len(files) == 3 and queued == files


@pytest.mark.asyncio
async def test_stremthru_without_a_gate_still_drops_extras(monkeypatch):
    use(monkeypatch, Catalog())
    token = identity.current_gate.set(None)
    try:
        files, queued = await _stremthru_run(monkeypatch)
    finally:
        identity.current_gate.reset(token)
    assert files == [
        "Breaking.Bad.S01E01.Pilot.720p.mkv",
        "Talking.Bad.S01E01.HDTV.x264-2HD.mp4",
    ]
    assert queued == files


@pytest.mark.asyncio
async def test_stremthru_movie_request_keeps_extras(monkeypatch):
    # extras are only skipped when an episode is requested
    use(monkeypatch, Catalog())
    token = identity.current_gate.set(None)
    try:
        files, _ = await _stremthru_run(monkeypatch, video_id=BB)
    finally:
        identity.current_gate.reset(token)
    assert any("Deleted" in f for f in files)
