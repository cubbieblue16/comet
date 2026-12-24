"""New-show year gate: the "No Year for New Show" rule is lifted only when the
series search lists the requested show as the one series of its name.

Each case runs on new results (filter_manager -> filter_worker) and on stored
rows (get_cached_torrents). No network: the search is replaced.
"""

import asyncio
import time
from datetime import date
from types import SimpleNamespace

import orjson
import pytest
from RTN import parse

from comet.core.models import settings
from comet.services import debrid_account_scraper, identity, orchestration
from comet.services.identity import NewShowYearGate

THIS_YEAR = date.today().year
TIMBERLAKE = "tt52101992"
SCRUBS_NEW = "tt40197357"
SCRUBS_OLD = "tt0285403"

TIMBERLAKE_HITS = [
    (TIMBERLAKE, "Timberlake"),
    ("tt35518050", "Timberline"),
    ("tt5864102", "Timberland"),
]
SCRUBS_HITS = [
    (SCRUBS_NEW, "Scrubs"),
    (SCRUBS_OLD, "Scrubs"),
    ("tt1350342", "Scrubs: Interns"),
]

TIMBERLAKE_NAMES = [
    "TIMBERLAKE.S01E01.1080p.WEB.H264-THEGAME",
    "Timberlake.S01E01.720p.WEB-DL.x264-GRP",
]
SCRUBS_YEARLESS = [
    "Scrubs.S01E01.1080p.WEB.H264-GRP",
    "Scrubs.S01E01.720p.BluRay.x264-GRP",
]
SCRUBS_DATED = [f"Scrubs.{THIS_YEAR}.S01E01.1080p.WEB.H264-GRP"]


def run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    identity.reset_state()
    monkeypatch.setattr(settings, "NEW_SHOW_YEAR_GATE_LOOKUP", True)
    monkeypatch.setattr(settings, "IDENTITY_GATE_ENABLED", True)
    yield
    identity.reset_state()


class Search:
    """Stand-in for _fetch_cinemeta."""

    def __init__(self, hits=(), exc=None, delay=0.0):
        self.hits = list(hits)
        self.exc = exc
        self.delay = delay
        self.calls = []

    async def __call__(self, title):
        self.calls.append(title)
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.exc:
            raise self.exc
        return list(self.hits)


def use(monkeypatch, search):
    monkeypatch.setattr(identity, "_fetch_cinemeta", search)
    return search


def manager(
    title, media_id, year=THIS_YEAR, year_end=None, media_type="series", aliases=None
):
    series = media_type == "series"
    return orchestration.TorrentManager(
        media_type=media_type,
        media_full_id=f"{media_id}:1:1" if series else media_id,
        media_only_id=media_id,
        title=title,
        year=year,
        year_end=year_end,
        season=1 if series else None,
        episode=1 if series else None,
        aliases=aliases or {},
        remove_adult_content=False,
    )


def new_results(tm, names):
    scraped = [
        {
            "infoHash": f"h{i}",
            "title": name,
            "fileIndex": None,
            "seeders": 1,
            "size": 1,
            "tracker": "DMM",
            "sources": [],
        }
        for i, name in enumerate(names)
    ]
    run(tm.filter_manager("X", scraped))
    return [t["title"] for t in tm.ready_to_cache]


def stored_rows(monkeypatch, tm, names):
    rows = [
        {
            "info_hash": f"h{i}",
            "file_index": None,
            "title": name,
            "seeders": 1,
            "size": 1,
            "tracker": "DMM",
            "sources_json": "[]",
            "parsed_json": orjson.dumps(parse(name).model_dump()).decode(),
            "episode": 1 if tm.media_type == "series" else None,
            "updated_at": 1,
        }
        for i, name in enumerate(names)
    ]

    async def fetch(media_id):
        return rows

    monkeypatch.setattr(tm, "_fetch_cached_rows", fetch)
    run(tm.get_cached_torrents())
    return [t["title"] for t in tm.torrents.values()]


def both_paths(monkeypatch, names, *args, **kw):
    new = new_results(manager(*args, **kw), names)
    stored = stored_rows(monkeypatch, manager(*args, **kw), names)
    assert stored == new, "stored rows and new results disagree"
    return new


def test_only_requested_show_of_the_name_keeps_yearless(monkeypatch):
    search = use(monkeypatch, Search(TIMBERLAKE_HITS))
    kept = both_paths(monkeypatch, TIMBERLAKE_NAMES, "Timberlake", TIMBERLAKE)
    assert kept == TIMBERLAKE_NAMES
    # the second request is answered from the cache
    assert search.calls == ["Timberlake"]


def test_show_started_last_year_keeps_yearless(monkeypatch):
    use(monkeypatch, Search(TIMBERLAKE_HITS))
    kept = both_paths(
        monkeypatch, TIMBERLAKE_NAMES, "Timberlake", TIMBERLAKE, year=THIS_YEAR - 1
    )
    assert kept == TIMBERLAKE_NAMES


def test_requested_show_plus_same_name_series_requires_year(monkeypatch):
    use(monkeypatch, Search(SCRUBS_HITS))
    kept = both_paths(
        monkeypatch, SCRUBS_YEARLESS + SCRUBS_DATED, "Scrubs", SCRUBS_NEW
    )
    assert kept == SCRUBS_DATED


@pytest.mark.parametrize("other_name", ["SCRUBS", "The Scrubs"])
def test_same_name_is_compared_canonically(monkeypatch, other_name):
    use(monkeypatch, Search([(SCRUBS_NEW, "Scrubs"), (SCRUBS_OLD, other_name)]))
    assert both_paths(monkeypatch, SCRUBS_YEARLESS, "Scrubs", SCRUBS_NEW) == []


def test_other_series_with_requested_show_unlisted_requires_year(monkeypatch):
    use(monkeypatch, Search([(SCRUBS_OLD, "Scrubs")]))
    assert both_paths(monkeypatch, SCRUBS_YEARLESS, "Scrubs", SCRUBS_NEW) == []


@pytest.mark.parametrize(
    "hits",
    [[], TIMBERLAKE_HITS[1:], [("tt0000001", "Scrubs")]],
    ids=["empty", "only-near-names", "only-other-titles"],
)
def test_requested_show_not_listed_requires_year_and_is_not_cached(monkeypatch, hits):
    search = use(monkeypatch, Search(hits))
    assert both_paths(monkeypatch, TIMBERLAKE_NAMES, "Timberlake", TIMBERLAKE) == []
    assert search.calls == ["Timberlake", "Timberlake"]
    # once the catalog lists the show, the next request sees it
    search.hits = list(TIMBERLAKE_HITS)
    kept = both_paths(monkeypatch, TIMBERLAKE_NAMES, "Timberlake", TIMBERLAKE)
    assert kept == TIMBERLAKE_NAMES


def test_shared_name_is_cached_when_requested_show_is_not_listed(monkeypatch):
    search = use(
        monkeypatch, Search([(SCRUBS_OLD, "Scrubs"), ("tt0000001", "Scrubs")])
    )
    assert both_paths(monkeypatch, SCRUBS_YEARLESS, "Scrubs", SCRUBS_NEW) == []
    assert search.calls == ["Scrubs"]


def test_cached_answer_does_not_relax_another_show_of_the_name(monkeypatch):
    use(monkeypatch, Search(TIMBERLAKE_HITS))
    first = NewShowYearGate("Timberlake", THIS_YEAR, None, TIMBERLAKE, "series")
    other = NewShowYearGate("Timberlake", THIS_YEAR, None, "tt0000001", "series")
    assert run(first.required()) is False
    assert run(other.required()) is True


@pytest.mark.parametrize("exc", [RuntimeError("HTTP 503"), asyncio.TimeoutError()])
def test_search_failure_requires_year(monkeypatch, exc):
    search = use(monkeypatch, Search(exc=exc))
    assert both_paths(monkeypatch, TIMBERLAKE_NAMES, "Timberlake", TIMBERLAKE) == []
    # the second request is inside the back-off
    assert search.calls == ["Timberlake"]


def test_slow_search_requires_year(monkeypatch):
    use(monkeypatch, Search(TIMBERLAKE_HITS, delay=1.0))
    tm = manager("Timberlake", TIMBERLAKE)
    tm.new_show_year_gate.lookup_timeout = 0.01
    assert new_results(tm, TIMBERLAKE_NAMES) == []


def test_decided_once_per_request(monkeypatch):
    search = use(monkeypatch, Search(exc=RuntimeError("down")))
    tm = manager("Timberlake", TIMBERLAKE)
    stored_rows(monkeypatch, tm, TIMBERLAKE_NAMES[:1])
    new_results(tm, TIMBERLAKE_NAMES * 30)
    assert run(tm.new_show_year_gate.required()) is True
    assert search.calls == ["Timberlake"]


def test_setting_off_requires_year_without_a_search(monkeypatch):
    monkeypatch.setattr(settings, "NEW_SHOW_YEAR_GATE_LOOKUP", False)
    search = use(monkeypatch, Search(TIMBERLAKE_HITS))
    assert both_paths(monkeypatch, TIMBERLAKE_NAMES, "Timberlake", TIMBERLAKE) == []
    assert search.calls == []


@pytest.mark.parametrize("media_id", ["tmdb:123", "12345", "", None])
def test_non_imdb_id_requires_year_without_a_search(monkeypatch, media_id):
    search = use(monkeypatch, Search(TIMBERLAKE_HITS))
    gate = NewShowYearGate("Timberlake", THIS_YEAR, None, media_id, "series")
    assert run(gate.required()) is True
    assert search.calls == []


@pytest.mark.parametrize(
    "names,title,kw",
    [
        (["Daredevil.Born.Again.S01E01.1080p.WEB.H264-GRP"], "Daredevil: Born Again", {}),
        (TIMBERLAKE_NAMES, "Timberlake", {"year": THIS_YEAR - 2}),
        (TIMBERLAKE_NAMES, "Timberlake", {"year_end": THIS_YEAR}),
        (TIMBERLAKE_NAMES, "Timberlake", {"year": None}),
        (["Timberlake.1080p.WEB.H264-GRP"], "Timberlake", {"media_type": "movie"}),
    ],
    ids=["multi-word", "older", "ended", "no-year", "movie"],
)
def test_non_candidates_unchanged_and_not_searched(monkeypatch, names, title, kw):
    search = use(monkeypatch, Search([("tt0000001", title)]))
    monkeypatch.setattr(settings, "MOVIE_REMAKE_GATE", False)
    monkeypatch.setattr(settings, "NEW_SHOW_YEAR_GATE_LOOKUP", False)
    before = both_paths(monkeypatch, names, title, TIMBERLAKE, **kw)
    monkeypatch.setattr(settings, "NEW_SHOW_YEAR_GATE_LOOKUP", True)
    after = both_paths(monkeypatch, names, title, TIMBERLAKE, **kw)
    # none of these were subject to the rule, so nothing is dropped
    assert after == before == names
    assert search.calls == []


# ---- back-off after a failed lookup ----------------------------------------


def test_failed_lookup_backs_off_then_asks_again(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(
        identity,
        "time",
        SimpleNamespace(time=lambda: clock[0], monotonic=time.monotonic),
    )
    search = use(monkeypatch, Search(TIMBERLAKE_HITS, exc=RuntimeError("down")))

    def required():
        gate = NewShowYearGate("Timberlake", THIS_YEAR, None, TIMBERLAKE, "series")
        return run(gate.required())

    assert required() is True
    search.exc = None
    clock[0] += identity.NEW_SHOW_FAILURE_BACKOFF - 1
    assert required() is True
    assert search.calls == ["Timberlake"]
    clock[0] += 2
    assert required() is False
    assert search.calls == ["Timberlake", "Timberlake"]


def test_slow_lookup_starts_the_back_off(monkeypatch):
    search = use(monkeypatch, Search(TIMBERLAKE_HITS, delay=1.0))
    for _ in range(2):
        tm = manager("Timberlake", TIMBERLAKE)
        tm.new_show_year_gate.lookup_timeout = 0.01
        assert run(tm.new_show_year_gate.required()) is True
    assert search.calls == ["Timberlake"]


# ---- qualified catalog names -----------------------------------------------


@pytest.mark.parametrize(
    "other_name",
    [f"Scrubs ({q})" for q in ("US", "USA", "UK", "AU", "CA", "NZ", "2001")],
)
def test_qualified_name_is_the_same_name(monkeypatch, other_name):
    use(monkeypatch, Search([(SCRUBS_NEW, "Scrubs"), (SCRUBS_OLD, other_name)]))
    assert both_paths(monkeypatch, SCRUBS_YEARLESS, "Scrubs", SCRUBS_NEW) == []


# ---- lifted requirement admits only the show itself ------------------------

OTHER_TITLES = [
    "Saturday.Night.Live.S01E01.Justin.Timberlake",
    "Finding.Timberlake.S01E01",
    "Timberlane.S01E01",
]
OWN_TITLES = [
    "TIMBERLAKE.S01E01.1080p.WEB.H264-THEGAME",
    "Timberlake S01E01 Big Justin Little Justin 2160p ATVP WEB-DL",
]


def test_lifted_requirement_drops_other_titles(monkeypatch):
    use(monkeypatch, Search(TIMBERLAKE_HITS))
    kept = both_paths(monkeypatch, OTHER_TITLES + OWN_TITLES, "Timberlake", TIMBERLAKE)
    assert kept == OWN_TITLES


def test_lifted_requirement_keeps_an_alias(monkeypatch):
    use(monkeypatch, Search(TIMBERLAKE_HITS))
    names = ["Timberlake.Unscripted.S01E01.1080p.WEB.H264-GRP"]
    assert both_paths(monkeypatch, names, "Timberlake", TIMBERLAKE) == []
    kept = both_paths(
        monkeypatch,
        names,
        "Timberlake",
        TIMBERLAKE,
        aliases={"ez": ["Timberlake: Unscripted"]},
    )
    assert kept == names


def test_other_titles_with_a_year_are_served_as_before(monkeypatch):
    # the old rule never dropped these, so the narrowing must not either
    names = [f"Timberlane.{THIS_YEAR}.S01E01.1080p.WEB.H264-GRP"]
    use(monkeypatch, Search(exc=RuntimeError("down")))
    assert both_paths(monkeypatch, names, "Timberlake", TIMBERLAKE) == names
    identity.reset_state()
    use(monkeypatch, Search(TIMBERLAKE_HITS))
    assert both_paths(monkeypatch, names, "Timberlake", TIMBERLAKE) == names


def test_account_torrents_drop_other_titles(monkeypatch):
    names = OTHER_TITLES + OWN_TITLES
    kept = _account_titles(monkeypatch, names=names, require_new_show_year=False)
    assert kept == OWN_TITLES


# ---- debrid account torrents ----------------------------------------------


def _account_titles(monkeypatch, names=TIMBERLAKE_NAMES, **kw):
    async def fetch_all(query, params, **_):
        return [
            {"info_hash": f"h{i}", "name": name, "size": 1, "status": "cached"}
            for i, name in enumerate(names)
        ]

    monkeypatch.setattr(debrid_account_scraper.database, "fetch_all", fetch_all)
    torrents, _ = run(
        debrid_account_scraper.get_account_torrents_for_media(
            [{"service": "torbox", "apiKey": "test-key"}],
            "series",
            "Timberlake",
            THIS_YEAR,
            None,
            1,
            1,
            {},
            False,
            **kw,
        )
    )
    return [t["title"] for t in torrents.values()]


def test_account_torrents_follow_the_decision(monkeypatch):
    assert _account_titles(monkeypatch) == []
    assert _account_titles(monkeypatch, require_new_show_year=True) == []
    assert _account_titles(monkeypatch, require_new_show_year=False) == TIMBERLAKE_NAMES


@pytest.mark.parametrize(
    "title,media_id,hits,required",
    [
        ("Timberlake", TIMBERLAKE, TIMBERLAKE_HITS, False),
        ("Scrubs", SCRUBS_NEW, SCRUBS_HITS, True),
    ],
)
def test_stream_endpoint_passes_decision_to_account_scrape(
    monkeypatch, title, media_id, hits, required
):
    from comet.api.endpoints import stream as stream_module

    use(monkeypatch, Search(hits))
    seen = {}

    class Stop(Exception):
        pass

    async def nothing(*a, **kw):
        return None

    async def account(*a, **kw):
        seen.update(kw)
        raise Stop

    class Metadata:
        def __init__(self, session):
            pass

        async def fetch_metadata_and_aliases(self, *a):
            metadata = {
                "title": title,
                "year": THIS_YEAR,
                "year_end": None,
                "season": 1,
                "episode": 1,
            }
            return metadata, {}

    class Index:
        def __init__(self, session):
            pass

        async def get_target_air_date(self, *a):
            return None

    class CacheState:
        def __init__(self, **kw):
            pass

        async def check_and_decide(self, count):
            return SimpleNamespace(
                lock_acquired=False,
                should_return_wait_message=False,
                should_show_first_search_message=False,
                should_scrape_background=False,
                should_scrape_now=False,
            )

    async def cached(self):
        self.primary_cached = True

    monkeypatch.setattr(
        stream_module,
        "config_check",
        lambda *a, **kw: {
            "_debridEntries": [{"service": "torbox", "apiKey": "test-key"}],
            "_enableTorrent": False,
            "deduplicateStreams": False,
            "scrapeDebridAccountTorrents": True,
            "sortCachedUncachedTogether": False,
            "removeTrash": False,
        },
    )
    monkeypatch.setattr(settings, "DIGITAL_RELEASE_FILTER", False)
    monkeypatch.setattr(stream_module.http_client_manager, "get_session", nothing)
    monkeypatch.setattr(stream_module, "MetadataScraper", Metadata)
    monkeypatch.setattr(stream_module, "EpisodeIndexService", Index)
    monkeypatch.setattr(stream_module, "DateEpisodeResolver", lambda session: None)
    monkeypatch.setattr(stream_module, "CacheStateManager", CacheState)
    monkeypatch.setattr(stream_module, "get_client_ip", lambda request: "127.0.0.1")
    monkeypatch.setattr(stream_module, "ensure_account_snapshot_ready", nothing)
    monkeypatch.setattr(stream_module, "schedule_account_snapshot_refresh", nothing)
    monkeypatch.setattr(stream_module, "get_account_torrents_for_media", account)
    monkeypatch.setattr(orchestration.TorrentManager, "get_cached_torrents", cached)

    with pytest.raises(Stop):
        run(
            stream_module.stream(
                SimpleNamespace(), "series", f"{media_id}:1:1", SimpleNamespace()
            )
        )
    assert seen["require_new_show_year"] is required
