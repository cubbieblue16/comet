"""A same-title remake served for an older movie ("The Little Mermaid 2023"
listed for the 1989 film, "Dumbo 2019" for the 1941 film).

The later-year gate keeps a later year under the same title, because it can be
the same film (festival year against release year). The remake gate asks the
catalog: it rejects the release only when another movie of the same name came
out in exactly the release's year. Everything unknown keeps the release.

No network: Cinemeta is faked.
"""

import asyncio
import time

import orjson
import pytest
from RTN import parse

from comet.core.models import settings
from comet.services import identity
from comet.services.identity import RemakeGate

TITLE = "The Little Mermaid"
YEAR = 1989
LM = "tt0097757"
REMAKE = "tt5971474"
BEAVERS = "tt12818328"

# (id, name, year), as the Cinemeta movie search lists them
LITTLE_MERMAIDS = [
    (LM, "The Little Mermaid", 1989),
    (REMAKE, "The Little Mermaid", 2023),
    ("tt5493944", "The Little Mermaid", 2018),
    ("tt27722894", "The Little Mermaid", 2024),
    ("tt0240684", "The Little Mermaid II: Return to the Sea", 2000),
]

R2023 = "The.Little.Mermaid.2023.1080p.WEB-DL.DDP5.1.H.264-GRP"
R1989 = "The.Little.Mermaid.1989.1080p.BluRay.x264-GRP"
R2019 = "The.Little.Mermaid.2019.1080p.BluRay.x264-GRP"
NO_YEAR = "The.Little.Mermaid.1080p.WEB-DL-GRP"
COLLECTION = "The.Little.Mermaid.Collection.2023.1989.1080p.BluRay-GRP"


class Catalog:
    def __init__(self, movies=LITTLE_MERMAIDS, delay=0.0, exc=None):
        self.movies = movies
        self.delay = delay
        self.exc = exc
        self.calls = []

    async def __call__(self, title):
        self.calls.append(title)
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.exc:
            raise self.exc
        return list(self.movies)


def run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    identity.reset_state()
    monkeypatch.setattr(settings, "MOVIE_REMAKE_GATE", True)
    monkeypatch.setattr(settings, "MOVIE_LATER_YEAR_GATE", True)
    yield
    identity.reset_state()


def use(monkeypatch, catalog):
    monkeypatch.setattr(identity, "_fetch_cinemeta_movies", catalog)
    return catalog


def items(*names):
    return [{"infoHash": n, "title": n, "parsed": parse(n)} for n in names]


def titles(found):
    return [t["title"] for t in found]


def gate(title=TITLE, year=YEAR, media_id=LM, media_type="movie", **kw):
    aliases = kw.pop("aliases", {})
    year_end = kw.pop("year_end", None)
    return RemakeGate(title, aliases, year, year_end, media_id, media_type, **kw)


# ---- the rule ------------------------------------------------------------


def test_remake_dropped_own_and_unlisted_years_kept(monkeypatch):
    cat = use(monkeypatch, Catalog())
    out = run(gate().filter(items(R2023, R1989, R2019, NO_YEAR)))
    assert titles(out) == [R1989, R2019, NO_YEAR]
    assert cat.calls == [TITLE]


def test_marked_reissue_kept_without_lookup(monkeypatch):
    # another "Beauty and the Beast" came out in 2010; the Diamond Edition of
    # that year is still the 1991 film
    bb = "tt0101414"
    cat = use(monkeypatch, Catalog([(bb, "Beauty and the Beast", 1991), ("tt1410051", "Beauty and the Beast", 2010)]))
    reissue = "Beauty.and.the.Beast.2010.Diamond.Edition.1080p.BluRay.x264-GRP"
    other = "Beauty.and.the.Beast.2010.1080p.BluRay.x264-GRP"
    g = gate("Beauty and the Beast", 1991, bb)
    assert titles(run(g.filter(items(reissue)))) == [reissue]
    assert cat.calls == []
    assert titles(run(g.filter(items(reissue, other)))) == [reissue]


def test_same_film_with_later_year_kept(monkeypatch):
    # the catalog has only the requested film: its "2024" releases stay
    cat = use(monkeypatch, Catalog([(BEAVERS, "Hundreds of Beavers", 2022)]))
    name = "Hundreds of Beavers 2024 1080p AMZN WEB-DL AAC2 0 H 264-FLUX mkv"
    g = gate("Hundreds of Beavers", 2022, BEAVERS)
    assert titles(run(g.filter(items(name)))) == [name]
    assert cat.calls == ["Hundreds of Beavers"]


def test_release_naming_the_movie_year_kept_without_lookup(monkeypatch):
    cat = use(monkeypatch, Catalog())
    assert parse(COLLECTION).year == 2023
    assert titles(run(gate().filter(items(COLLECTION)))) == [COLLECTION]
    assert cat.calls == []


def test_requested_id_in_that_year_is_not_a_remake(monkeypatch):
    use(monkeypatch, Catalog([(LM, "The Little Mermaid", 2023)]))
    assert titles(run(gate().filter(items(R2023)))) == [R2023]


def test_other_name_in_that_year_is_not_a_remake(monkeypatch):
    use(monkeypatch, Catalog([(REMAKE, "The Little Mermaid Returns", 2023)]))
    assert titles(run(gate().filter(items(R2023)))) == [R2023]


def test_rejection_names_the_release_and_the_first_movie_of_that_year(monkeypatch):
    seen = []
    monkeypatch.setattr(identity, "_log_rejection", seen.append)
    use(
        monkeypatch,
        Catalog(LITTLE_MERMAIDS + [("tt27834173", "The Little Mermaid", 2023)]),
    )
    assert run(gate().filter(items(R2023))) == []
    (line,) = seen
    for part in (R2023, "Year: 2023", f"{REMAKE} (2023)", LM):
        assert part in line
    assert "tt27834173" not in line


def test_alias_and_article_order_count_as_the_same_name(monkeypatch):
    use(monkeypatch, Catalog([(REMAKE, "Little Mermaid, The", 2023)]))
    assert run(gate().filter(items(R2023))) == []
    identity.reset_state()
    use(monkeypatch, Catalog([(REMAKE, "La Sirenita", 2023)]))
    g = gate(aliases={"ez": ["La Sirenita"]})
    assert run(g.filter(items(R2023))) == []


def test_joined_spelling_counts_as_the_same_name(monkeypatch):
    fo, other = "tt0119094", "tt2000001"
    use(monkeypatch, Catalog([(fo, "Face/Off", 1997), (other, "Face Off", 2023)]))
    name = "Face.Off.2023.1080p.WEB-DL-GRP"
    assert run(gate("Face/Off", 1997, fo).filter(items(name))) == []


@pytest.mark.parametrize(
    "kw",
    [
        {"media_type": "series"},
        {"media_id": "12345"},
        {"media_id": "kitsu:1"},
        {"media_id": None},
        {"year": None},
        {"year_end": 2030},
    ],
)
def test_out_of_scope_requests_untouched_without_lookup(monkeypatch, kw):
    cat = use(monkeypatch, Catalog())
    assert titles(run(gate(**kw).filter(items(R2023)))) == [R2023]
    assert cat.calls == []


def test_setting_off_drops_nothing_and_looks_nothing_up(monkeypatch):
    cat = use(monkeypatch, Catalog())
    monkeypatch.setattr(settings, "MOVIE_REMAKE_GATE", False)
    assert titles(run(gate().filter(items(R2023, R1989)))) == [R2023, R1989]
    assert cat.calls == []


def test_no_candidates_no_lookup(monkeypatch):
    cat = use(monkeypatch, Catalog())
    names = [R1989, NO_YEAR, "The.Little.Mermaid.1990.720p-GRP", COLLECTION]
    assert titles(run(gate().filter(items(*names)))) == names
    assert run(gate().filter([])) == []
    assert cat.calls == []


# ---- which same-name films count -----------------------------------------


def listing(title, size, own_id, own_year, own_rank, others):
    """A catalog result of `size` entries in search order: the requested film at
    own_rank (0: not listed), same-name films at others {rank: year}, unrelated
    films everywhere else."""
    movies = []
    for rank in range(1, size + 1):
        if rank == own_rank:
            movies.append((own_id, title, own_year))
        elif rank in others:
            movies.append((f"tt8{rank:06d}", title, others[rank]))
        else:
            movies.append((f"tt9{rank:06d}", f"Unrelated {rank}", 1950))
    return movies


# positions as measured on Cinemeta
@pytest.mark.parametrize(
    "title,own_id,own_year,own_rank,others,rejected",
    [
        ("Titanic", "tt0120338", 1997, 1, {5: 2023, 14: 2012, 15: 2018}, {2023}),
        ("Alien", "tt0078748", 1979, 1, {15: 2024}, set()),
        ("The Little Mermaid", LM, 1989, 2, {1: 2023, 3: 2018, 4: 2024, 14: 2021}, {2023, 2018, 2024}),
        ("Dumbo", "tt0033563", 1941, 1, {2: 2019}, {2019}),
        ("Silent Night", "tt11628854", 2021, 2, {1: 2023}, {2023}),
        ("Inside", "tt0856288", 2007, 5, {4: 2023, 9: 2012, 10: 2024, 14: 2016}, {2023, 2012, 2024}),
        ("Beauty and the Beast", "tt0101414", 1991, 1, {2: 2017, 3: 2014, 6: 2010, 13: 1977}, {2017, 2014, 2010}),
        # requested film not in the results: only the first ten count
        ("Dumbo", "tt0033563", 1941, 0, {10: 2019, 11: 2022}, {2019}),
        # listed above the requested film: counts at any rank
        ("Inside", "tt0856288", 2007, 15, {12: 2023, 16: 2024}, {2023}),
    ],
    ids=["titanic", "alien", "mermaid", "dumbo", "silent-night", "inside", "beauty", "own-unlisted", "above-own"],
)
def test_only_well_known_films_count(monkeypatch, title, own_id, own_year, own_rank, others, rejected):
    size = max([own_rank, *others])
    use(monkeypatch, Catalog(listing(title, size, own_id, own_year, own_rank, others)))
    name = title.replace(" ", ".")
    names = {y: f"{name}.{y}.1080p.WEB-DL.DDP5.1.H.264-GRP" for y in others.values()}
    out = titles(run(gate(title, own_year, own_id).filter(items(*names.values()))))
    assert out == [n for y, n in names.items() if y not in rejected]


def test_an_entry_without_a_year_still_takes_a_rank(monkeypatch):
    movies = [(f"tt70000{i:02d}", TITLE, None) for i in range(identity.REMAKE_MAX_RANK)]
    use(monkeypatch, Catalog(movies + [(REMAKE, TITLE, 2023)]))
    assert titles(run(gate().filter(items(R2023)))) == [R2023]


def test_year_of_the_requested_film_is_never_a_remake_year(monkeypatch):
    use(monkeypatch, Catalog([(REMAKE, TITLE, 2023), (LM, TITLE, 2023), ("tt5493944", TITLE, 2019)]))
    assert titles(run(gate().filter(items(R2023, R2019)))) == [R2023]


# ---- one lookup, and the cache -------------------------------------------


def test_one_lookup_for_many_candidates_and_calls(monkeypatch):
    cat = use(monkeypatch, Catalog(delay=0.02))
    many = [f"The.Little.Mermaid.2023.1080p.WEB-DL-GRP{i}" for i in range(50)]
    g = gate()

    async def concurrent():
        return await asyncio.gather(g.filter(items(*many)), g.filter(items(R2023)))

    assert run(concurrent()) == [[], []]
    assert run(g.filter(items(R2023, R2019))) != []
    assert cat.calls == [TITLE]


def test_answer_is_cached_across_requests(monkeypatch):
    cat = use(monkeypatch, Catalog())
    run(gate().filter(items(R2023)))
    assert run(gate().filter(items(R2023))) == []
    assert cat.calls == [TITLE]
    # the same search answers the remake's own request, decided per id
    g = gate(year=2018, media_id="tt5493944")
    assert titles(run(g.filter(items(R2023, R2019)))) == [R2019]
    assert cat.calls == [TITLE]


def test_cache_ttl_is_long_for_a_shared_name_short_for_a_unique_one(monkeypatch):
    use(monkeypatch, Catalog())
    run(gate().filter(items(R2023)))
    use(monkeypatch, Catalog([(LM, "The Little Mermaid", 1989)]))
    run(gate("Little Mermaid").filter(items(R2023)))
    now = time.time()
    shared = identity._cache["movie:the little mermaid"][0] - now
    unique = identity._cache["movie:little mermaid"][0] - now
    assert shared > identity._NEGATIVE_TTL >= unique > 0


@pytest.mark.parametrize(
    "catalog",
    [
        Catalog(exc=RuntimeError("cinemeta down")),
        Catalog(exc=ValueError("junk")),
        Catalog(delay=10),
    ],
    ids=["error", "junk", "timeout"],
)
def test_failed_lookup_keeps_everything_and_is_not_cached(monkeypatch, catalog):
    catalog.calls = []
    cat = use(monkeypatch, catalog)
    g = gate(lookup_timeout=0.05)
    t0 = time.monotonic()
    assert titles(run(g.filter(items(R2023, R2019)))) == [R2023, R2019]
    # not retried within the request ...
    assert titles(run(g.filter(items(R2023)))) == [R2023]
    assert time.monotonic() - t0 < 1.0
    assert len(cat.calls) == 1
    assert not identity._cache
    # ... the next request does not wait on a catalog that just failed ...
    assert titles(run(gate(lookup_timeout=0.05).filter(items(R2023)))) == [R2023]
    assert len(cat.calls) == 1
    # ... and asks again once the back-off is over
    monkeypatch.setattr(identity, "_remake_down_until", 0.0)
    run(gate(lookup_timeout=0.05).filter(items(R2023)))
    assert len(cat.calls) == 2


def test_backoff_does_not_block_a_cached_answer(monkeypatch):
    cat = use(monkeypatch, Catalog())
    assert titles(run(gate().filter(items(R2023, R1989)))) == [R1989]
    monkeypatch.setattr(identity, "_remake_down_until", time.time() + 60)
    # a title already in the cache is still judged during an outage
    assert titles(run(gate().filter(items(R2023, R1989)))) == [R1989]
    assert len(cat.calls) == 1


def test_gate_crash_keeps_everything(monkeypatch):
    use(monkeypatch, Catalog([("only", "two")]))  # wrong shape from the catalog
    assert titles(run(gate().filter(items(R2023)))) == [R2023]


def test_budget_is_three_seconds():
    assert gate().lookup_timeout == identity.REMAKE_TIMEOUT == 3.0


def test_empty_answer_is_not_cached_and_starts_no_backoff(monkeypatch):
    cat = use(monkeypatch, Catalog([]))
    g = gate()
    assert titles(run(g.filter(items(R2023)))) == [R2023]
    # one search per request all the same
    assert titles(run(g.filter(items(R2023)))) == [R2023]
    assert len(cat.calls) == 1
    assert not identity._cache
    assert identity._remake_down_until == 0.0
    # the next request asks again and can use the answer
    cat.movies = LITTLE_MERMAIDS
    assert run(gate().filter(items(R2023))) == []
    assert len(cat.calls) == 2


# ---- the HTTP layer -------------------------------------------------------


class _Response:
    def __init__(self, status=200, payload=None, exc=None):
        self.status, self.payload, self.exc = status, payload, exc

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def json(self, content_type=None):
        if self.exc:
            raise self.exc
        return self.payload


def _serve(monkeypatch, response):
    urls = []

    class Session:
        def get(self, url, **kw):
            urls.append(url)
            return response

    async def get_session():
        return Session()

    monkeypatch.setattr(identity.http_client_manager, "get_session", get_session)
    return urls


def test_movie_search_response_is_parsed(monkeypatch):
    def meta(imdb_id, info):
        return {"id": imdb_id, "name": TITLE, "releaseInfo": info, "type": "movie"}

    urls = _serve(
        monkeypatch,
        _Response(
            payload={
                "metas": [
                    meta(REMAKE, "2023"),
                    meta("tt0000002", "2019-2021"),
                    meta("tt0000003", None),
                    meta("tt0000004", ""),
                    meta("tt0000005", 2019),
                    meta("bad", "2019"),
                    {"id": "tt0000006", "name": TITLE},
                    "junk",
                ]
            }
        ),
    )
    assert run(identity._fetch_cinemeta_movies(TITLE)) == [
        (REMAKE, TITLE, 2023),
        ("tt0000002", TITLE, 2019),
        ("tt0000003", TITLE, None),
        ("tt0000004", TITLE, None),
        ("tt0000005", TITLE, None),
        ("tt0000006", TITLE, None),
    ]
    assert urls == [
        "https://v3-cinemeta.strem.io/catalog/movie/top/"
        "search=The%20Little%20Mermaid.json"
    ]


@pytest.mark.parametrize(
    "response",
    [
        _Response(status=503),
        _Response(exc=ValueError("not json")),
        _Response(payload={"nope": 1}),
        _Response(payload=[]),
        _Response(payload={"metas": []}),
        _Response(payload={"metas": [{"id": REMAKE, "name": TITLE}]}),
    ],
    ids=["503", "bad-json", "no-metas", "list", "empty", "no-releaseInfo"],
)
def test_bad_or_empty_responses_keep_everything(monkeypatch, response):
    urls = _serve(monkeypatch, response)
    assert titles(run(gate().filter(items(R2023)))) == [R2023]
    assert len(urls) == 1


# ---- both hook points -----------------------------------------------------


def _manager(**kw):
    from comet.services.orchestration import TorrentManager

    args = dict(
        media_type="movie",
        media_full_id=LM,
        media_only_id=LM,
        title=TITLE,
        year=YEAR,
        year_end=None,
        season=None,
        episode=None,
        aliases={},
        remove_adult_content=False,
    )
    args.update(kw)
    return TorrentManager(**args)


def _row(h, name):
    return {
        "info_hash": h,
        "file_index": None,
        "title": name,
        "seeders": 1,
        "size": 1,
        "tracker": "DMM",
        "sources_json": "[]",
        "parsed_json": orjson.dumps(parse(name).model_dump()).decode(),
        "episode": None,
        "updated_at": 1,
    }


def _scraped(*names):
    return [{"infoHash": f"h-{n}", "title": n, "fileIndex": None} for n in names]


def _stored(monkeypatch, tm, *names):
    rows = [_row(f"h{i}", n) for i, n in enumerate(names)]

    async def fake_fetch(self, media_id):
        return rows

    monkeypatch.setattr(type(tm), "_fetch_cached_rows", fake_fetch)


def test_filter_manager_drops_the_remake_before_caching(monkeypatch):
    cat = use(monkeypatch, Catalog())
    tm = _manager()
    run(tm.filter_manager("X", _scraped(R2023, R1989, R2019)))
    assert [t["title"] for t in tm.ready_to_cache] == [R1989, R2019]
    assert cat.calls == [TITLE]


def test_stored_rows_of_the_remake_are_hidden(monkeypatch):
    cat = use(monkeypatch, Catalog())
    tm = _manager()
    _stored(monkeypatch, tm, R2023, R1989, R2019)
    run(tm.get_cached_torrents())
    assert [t["title"] for t in tm.torrents.values()] == [R1989, R2019]
    assert cat.calls == [TITLE]


def test_account_scrape_torrents_pass_the_remake_gate(monkeypatch):
    use(monkeypatch, Catalog())
    found = dict(zip(("a", "b"), items(R2023, R1989)))
    out = run(_manager().filter_account_torrents(found))
    assert out == {"b": found["b"]}
    assert run(_manager().filter_account_torrents({})) == {}


def test_one_lookup_across_stored_rows_and_scraper_batches(monkeypatch):
    cat = use(monkeypatch, Catalog(exc=RuntimeError("down")))
    tm = _manager()
    _stored(monkeypatch, tm, R2023)
    run(tm.get_cached_torrents())
    run(tm.filter_manager("X", _scraped(R2023)))
    run(tm.filter_manager("Y", _scraped(R2019)))
    assert len(cat.calls) == 1
    assert [t["title"] for t in tm.ready_to_cache] == [R2023, R2019]


def test_setting_off_restores_both_paths(monkeypatch):
    cat = use(monkeypatch, Catalog())
    monkeypatch.setattr(settings, "MOVIE_REMAKE_GATE", False)
    tm = _manager()
    _stored(monkeypatch, tm, R2023, R1989)
    run(tm.get_cached_torrents())
    run(tm.filter_manager("X", _scraped(R2023, R1989)))
    assert [t["title"] for t in tm.torrents.values()] == [R2023, R1989]
    assert [t["title"] for t in tm.ready_to_cache] == [R2023, R1989]
    assert cat.calls == []


def test_manager_survives_a_gate_crash(monkeypatch):
    async def crash(self, found):
        raise RuntimeError("gate bug")

    monkeypatch.setattr(RemakeGate, "filter", crash)
    tm = _manager()
    _stored(monkeypatch, tm, R2023)
    run(tm.get_cached_torrents())
    run(tm.filter_manager("X", _scraped(R2023)))
    assert [t["title"] for t in tm.torrents.values()] == [R2023]
    assert [t["title"] for t in tm.ready_to_cache] == [R2023]
