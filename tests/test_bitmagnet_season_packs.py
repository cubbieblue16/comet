"""BitMagnet scraper: season-pack query for series requests, one retry per
failed page, and a failed page is never read as "end of results"."""

import asyncio

import pytest
from RTN import parse

from comet.core.logger import logger
from comet.core.models import settings
from comet.scrapers import bitmagnet
from comet.scrapers.bitmagnet import BitmagnetScraper
from comet.scrapers.models import ScrapeRequest
from comet.utils.parsing import parsed_matches_target

URL = "http://bitmagnet.test"


def _hash(n: int) -> str:
    return f"{n:040x}"


def _xml(items):
    body = "".join(
        f"""<item><title>{title}</title>
        <torznab:attr name="size" value="1000" />
        <torznab:attr name="infohash" value="{info_hash}" />
        <torznab:attr name="seeders" value="3" /></item>"""
        for title, info_hash in items
    )
    return (
        '<rss xmlns:torznab="http://torznab.com/schemas/2015/feed">'
        f"<channel>{body}</channel></rss>"
    )


class _Response:
    def __init__(self, status, text):
        self.status = status
        self._text = text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def text(self):
        return self._text


class _Session:
    """handler(params, n) -> (status, text) or raises; n counts earlier calls
    with the same params."""

    def __init__(self, handler):
        self.handler = handler
        self.calls = []

    def get(self, url, params=None):
        params = dict(params)
        seen = sum(1 for c in self.calls if c == params)
        self.calls.append(params)
        status, text = self.handler(params, seen)
        return _Response(status, text)


def _scraper(handler):
    session = _Session(handler)
    return BitmagnetScraper(None, session, URL), session


def _series(season=1, episode=1, **kw):
    return ScrapeRequest(
        media_type="series",
        media_id=f"tt0903747:{season}:{episode}",
        media_only_id="tt0903747",
        title="Breaking Bad",
        season=season,
        episode=episode,
        **kw,
    )


MOVIE = ScrapeRequest(
    media_type="movie",
    media_id="tt1375666",
    media_only_id="tt1375666",
    title="Inception",
)

EXACT = [
    ("Breaking.Bad.S01E01.1080p", _hash(1)),
    ("Breaking.Bad.S01E01.720p", _hash(2)),
]
SEASON = [
    ("Breaking.Bad.S01.1080p.BluRay", _hash(10)),  # pack
    ("Breaking.Bad.S01E01.720p", _hash(2)),  # duplicate of exact result
    ("Breaking.Bad.S01E05.1080p", _hash(11)),  # other-episode single
    ("Breaking Bad Season 1 Complete", _hash(12)),  # pack
]


def _by_query(params, n):
    if "ep" in params:
        return 200, _xml(EXACT if params["offset"] == 0 else [])
    return 200, _xml(SEASON if params["offset"] == 0 else [])


@pytest.fixture(autouse=True)
def _fast_retry(monkeypatch):
    monkeypatch.setattr(bitmagnet, "PAGE_RETRY_DELAY", 0)
    monkeypatch.setattr(settings, "BITMAGNET_SEASON_PACKS", True)
    monkeypatch.setattr(settings, "BITMAGNET_MAX_CONCURRENT_PAGES", 5)
    monkeypatch.setattr(settings, "BITMAGNET_MAX_OFFSET", 15000)


@pytest.fixture
def warnings():
    captured = []
    sink = logger.add(lambda m: captured.append(str(m)), level="WARNING")
    yield captured
    logger.remove(sink)


@pytest.mark.asyncio
async def test_setting_off_sends_only_exact_episode_query(monkeypatch):
    monkeypatch.setattr(settings, "BITMAGNET_SEASON_PACKS", False)
    scraper, session = _scraper(_by_query)

    result = await scraper.scrape(_series())

    assert [t["infoHash"] for t in result] == [_hash(1), _hash(2)]
    assert session.calls
    assert all(c["ep"] == 1 and c["season"] == 1 for c in session.calls)


@pytest.mark.asyncio
async def test_season_query_merged_and_deduped_by_infohash():
    scraper, session = _scraper(_by_query)

    result = await scraper.scrape(_series())

    hashes = [t["infoHash"] for t in result]
    # exact-episode results first and unchanged, then the new items
    assert hashes[:2] == [_hash(1), _hash(2)]
    assert hashes == [_hash(1), _hash(2), _hash(10), _hash(11), _hash(12)]
    assert len(hashes) == len(set(hashes))
    season_only = [c for c in session.calls if "ep" not in c]
    assert season_only and all(c["season"] == 1 for c in season_only)
    assert all(
        c["t"] == "tvsearch" and c["imdbid"] == "tt0903747" for c in session.calls
    )


@pytest.mark.asyncio
async def test_exact_results_identical_with_and_without_packs(monkeypatch):
    scraper, _ = _scraper(_by_query)
    with_packs = await scraper.scrape(_series())
    monkeypatch.setattr(settings, "BITMAGNET_SEASON_PACKS", False)
    scraper, _ = _scraper(_by_query)
    without = await scraper.scrape(_series())
    assert with_packs[: len(without)] == without


@pytest.mark.asyncio
async def test_other_episode_singles_do_not_survive_comet_episode_filter():
    """The scraper hands every season-query item to Comet; the existing
    title-based scope filter (orchestration._matches_requested_scope ->
    parsed_matches_target) is what drops other-episode singles."""
    scraper, _ = _scraper(_by_query)
    result = await scraper.scrape(_series(season=1, episode=1))

    kept = {
        t["infoHash"] for t in result if parsed_matches_target(parse(t["title"]), 1, 1)
    }
    assert _hash(11) not in kept  # S01E05 single dropped
    assert {_hash(1), _hash(2), _hash(10), _hash(12)} <= kept  # packs + exact kept


@pytest.mark.asyncio
async def test_movie_path_unchanged():
    def handler(params, n):
        return 200, _xml([("Inception.2010.1080p", _hash(1))])

    scraper, session = _scraper(handler)
    result = await scraper.scrape(MOVIE)

    assert [t["infoHash"] for t in result] == [_hash(1)]
    # one query only (the pager fires a whole batch of pages at once)
    assert all(
        set(c) == {"t", "imdbid", "offset", "limit"} and c["t"] == "movie"
        for c in session.calls
    )
    assert sorted(c["offset"] for c in session.calls) == [0, 100, 200, 300, 400]


@pytest.mark.asyncio
async def test_season_level_request_has_no_second_query():
    scraper, session = _scraper(_by_query)
    await scraper.scrape(_series(season=1, episode=None))
    assert all("ep" not in c for c in session.calls)
    assert sorted(c["offset"] for c in session.calls) == [0, 100, 200, 300, 400]


@pytest.mark.asyncio
async def test_season_query_respects_max_offset_and_concurrency(monkeypatch):
    monkeypatch.setattr(settings, "BITMAGNET_MAX_OFFSET", 300)
    monkeypatch.setattr(settings, "BITMAGNET_MAX_CONCURRENT_PAGES", 2)

    def handler(params, n):
        base = params["offset"] * 10 + (0 if "ep" in params else 500000)
        return 200, _xml(
            [(f"Breaking.Bad.S01.part{i}", _hash(base + i)) for i in range(100)]
        )

    scraper, session = _scraper(handler)
    result = await scraper.scrape(_series())

    offsets = sorted({c["offset"] for c in session.calls})
    assert offsets == [0, 100, 200]
    # 3 pages per query, each page 100 distinct items
    assert len(session.calls) == 6
    assert len(result) == 600


@pytest.mark.parametrize(
    "failure",
    [
        lambda: (_ for _ in ()).throw(ConnectionError("boom")),
        lambda: (500, "<html>oops</html>"),
        lambda: (200, "<rss><channel><item>"),  # XML parse error
    ],
    ids=["exception", "non-200", "parse-error"],
)
@pytest.mark.asyncio
async def test_page_failing_once_is_retried_and_succeeds(failure):
    def handler(params, n):
        if "ep" in params and n == 0:
            return failure()
        return _by_query(params, n)

    scraper, session = _scraper(handler)
    result = await scraper.scrape(_series())

    assert [t["infoHash"] for t in result][:2] == [_hash(1), _hash(2)]
    first_page = [c for c in session.calls if "ep" in c and c["offset"] == 0]
    assert len(first_page) == 2  # first try failed, retry succeeded


@pytest.mark.asyncio
async def test_page_failing_twice_keeps_other_pages_and_logs_warning(warnings):
    def handler(params, n):
        if "ep" in params:
            return 200, _xml([])  # nothing for the exact query
        if params["offset"] == 100:
            return 500, "gateway timeout"
        start = params["offset"] * 10
        return 200, _xml(
            [(f"Breaking.Bad.S01.x{i}", _hash(start + i)) for i in range(100)]
        )

    scraper, session = _scraper(handler)
    result = await scraper.scrape(_series())

    # every other page of the batch (offsets 0, 200, 300, 400) is kept
    assert len(result) == 400
    failed = [c for c in session.calls if c["offset"] == 100 and "ep" not in c]
    assert len(failed) == 2  # one try plus one retry, no more
    # paging stops after the batch that contained the failure
    assert max(c["offset"] for c in session.calls) == 400
    text = "\n".join(warnings)
    assert "offset=100" in text and "HTTP 500" in text
    assert "http://" not in text  # no URL in the log


@pytest.mark.asyncio
async def test_xml_parse_error_twice_is_logged_not_silent(warnings):
    def handler(params, n):
        return 200, "<rss><channel><item>"

    scraper, session = _scraper(handler)
    result = await scraper.scrape(_series())

    assert result == []  # no exception escapes the scraper
    text = "\n".join(warnings)
    assert "XML parse error" in text and "offset=0" in text


@pytest.mark.asyncio
async def test_all_pages_fail_returns_quickly_without_paging_to_max_offset():
    def handler(params, n):
        raise ConnectionError("refused")

    scraper, session = _scraper(handler)
    result = await asyncio.wait_for(scraper.scrape(_series()), timeout=5)

    assert result == []
    # one batch per query (5 pages, 2 attempts each), then stop
    assert len(session.calls) == 2 * 5 * 2


@pytest.mark.asyncio
async def test_empty_body_is_end_of_results_not_a_failure(warnings):
    def handler(params, n):
        return 200, "   "

    scraper, session = _scraper(handler)
    assert await scraper.scrape(_series()) == []
    assert not warnings
    assert len(session.calls) == 2 * 5  # no retries on an empty page
