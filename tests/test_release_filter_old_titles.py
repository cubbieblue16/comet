"""Digital release filter: old movies that only have a theatrical (or other
non-digital) date on TMDB must not be blocked forever.

The real TMDBApi runs against a fake aiohttp session, and the filter's
database handle is replaced by an in-memory recorder, so nothing touches the
network or a real DB."""

import time
from datetime import datetime, timedelta, timezone

import pytest

import comet.metadata.filter as filter_module
from comet.metadata.filter import DigitalReleaseFilter

IMDB_ID = "tt1146433"
TMDB_ID = 21767
SENTINEL = 253402300799
DAY = 86400


class FakeResponse:
    def __init__(self, status, payload):
        self.status = status
        self._payload = payload

    async def json(self):
        return self._payload

    async def text(self):
        return ""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeSession:
    """Routes TMDB URLs to canned (status, payload) pairs."""

    def __init__(self, release_dates=None, providers=None, movie=None):
        self.routes = {
            f"/find/{IMDB_ID}": (200, {"movie_results": [{"id": TMDB_ID}]}),
            f"/movie/{TMDB_ID}/release_dates": release_dates or (200, {"results": []}),
            f"/movie/{TMDB_ID}/watch/providers": providers or (200, {"results": {}}),
            f"/movie/{TMDB_ID}": movie or (200, {}),
        }
        self.calls = []

    def get(self, url, headers=None):
        path = url.split("/3", 1)[1].split("?", 1)[0]
        self.calls.append(path)
        status, payload = self.routes[path]
        return FakeResponse(status, payload)


class FakeDatabase:
    def __init__(self):
        self.executed = []

    async def fetch_val(self, query, values=None):
        return None  # always a cache miss

    async def execute(self, query, values=None):
        self.executed.append(values)


@pytest.fixture
def db(monkeypatch):
    fake = FakeDatabase()
    monkeypatch.setattr(filter_module, "database", fake)
    return fake


def days_ago(n):
    return (datetime.now(timezone.utc) - timedelta(days=n)).strftime("%Y-%m-%d")


def days_ahead(n):
    return (datetime.now(timezone.utc) + timedelta(days=n)).strftime("%Y-%m-%d")


def release_dates_payload(*entries):
    """entries: (type, 'YYYY-MM-DD') pairs, all under one US result."""
    return (
        200,
        {
            "results": [
                {
                    "iso_3166_1": "US",
                    "release_dates": [
                        {"type": t, "release_date": f"{d}T00:00:00.000Z"}
                        for t, d in entries
                    ],
                }
            ]
        },
    )


async def run_filter(session):
    return await DigitalReleaseFilter().check_is_released(session, "movie", IMDB_ID)


def assert_blocked_one_day(db):
    (row,) = db.executed
    assert row["release_date"] == SENTINEL
    ttl = filter_module.settings.METADATA_CACHE_TTL
    # row is stamped so it expires one day from now, not a full TTL from now
    assert row["release_updated_at"] == pytest.approx(
        time.time() - ttl + DAY, abs=5
    )


def assert_released_normal_ttl(db):
    (row,) = db.executed
    assert row["release_date"] != SENTINEL
    assert row["release_date"] <= time.time()
    # normal TTL: stamped now, not shortened
    assert row["release_updated_at"] == pytest.approx(time.time(), abs=5)


# (a) theatrical-only 1981 title: released
@pytest.mark.asyncio
async def test_theatrical_only_1981_is_released(db):
    session = FakeSession(release_dates=release_dates_payload((3, "1981-12-14")))
    assert await run_filter(session) is True
    assert_released_normal_ttl(db)


# (b) theatrical 30 days ago: still in theatres, stays blocked
@pytest.mark.asyncio
async def test_recent_theatrical_only_stays_blocked(db):
    session = FakeSession(release_dates=release_dates_payload((3, days_ago(30))))
    assert await run_filter(session) is False
    assert_blocked_one_day(db)


# (c) boundary around 365 days
@pytest.mark.asyncio
async def test_364_days_blocked(db):
    session = FakeSession(release_dates=release_dates_payload((3, days_ago(364))))
    assert await run_filter(session) is False
    assert_blocked_one_day(db)


@pytest.mark.asyncio
async def test_366_days_released(db):
    session = FakeSession(release_dates=release_dates_payload((3, days_ago(366))))
    assert await run_filter(session) is True
    assert_released_normal_ttl(db)


# earliest date of ANY type wins, so a recent re-release does not block an old film
@pytest.mark.asyncio
async def test_earliest_of_any_type_is_used(db):
    session = FakeSession(
        release_dates=release_dates_payload((3, "1981-12-14"), (2, days_ago(10)))
    )
    assert await run_filter(session) is True
    assert_released_normal_ttl(db)


# (d) release_dates has no dates, primary release_date is 1981
@pytest.mark.asyncio
async def test_primary_release_date_fallback_old_is_released(db):
    session = FakeSession(movie=(200, {"release_date": "1981-12-14"}))
    assert await run_filter(session) is True
    assert_released_normal_ttl(db)
    assert f"/movie/{TMDB_ID}" in session.calls


@pytest.mark.asyncio
async def test_primary_release_date_fallback_recent_is_blocked(db):
    session = FakeSession(movie=(200, {"release_date": days_ago(30)}))
    assert await run_filter(session) is False
    assert_blocked_one_day(db)


# (e) no date anywhere
@pytest.mark.asyncio
async def test_no_date_anywhere_is_blocked(db):
    session = FakeSession(movie=(200, {"release_date": ""}))
    assert await run_filter(session) is False
    assert_blocked_one_day(db)


# (f) TMDB error or non-200 on the new call
@pytest.mark.asyncio
async def test_release_dates_non_200_stays_blocked(db):
    # The type 4/5 lookup and the new any-type lookup share this endpoint;
    # a 500 on it must not let the title through, and the primary
    # release_date (old) must not be consulted as a rescue.
    session = FakeSession(
        release_dates=(500, {}), movie=(200, {"release_date": "1981-12-14"})
    )
    assert await run_filter(session) is False
    assert_blocked_one_day(db)


@pytest.mark.asyncio
async def test_movie_endpoint_non_200_stays_blocked(db):
    session = FakeSession(movie=(404, {}))
    assert await run_filter(session) is False
    assert_blocked_one_day(db)


@pytest.mark.asyncio
async def test_new_call_exception_stays_blocked(db, monkeypatch):
    session = FakeSession(release_dates=release_dates_payload((3, "1981-12-14")))
    real_get = session.get
    state = {"release_dates_calls": 0}

    def flaky_get(url, headers=None):
        if url.endswith(f"/movie/{TMDB_ID}/release_dates"):
            state["release_dates_calls"] += 1
            # first call (type 4/5 lookup) is fine, the new call raises
            if state["release_dates_calls"] > 1:
                raise RuntimeError("boom")
        return real_get(url, headers=headers)

    session.get = flaky_get
    assert await run_filter(session) is False
    assert_blocked_one_day(db)


# (g) unchanged paths
@pytest.mark.asyncio
async def test_type4_past_is_released(db):
    session = FakeSession(release_dates=release_dates_payload((4, days_ago(10))))
    assert await run_filter(session) is True
    (row,) = db.executed
    assert row["release_date"] <= time.time()
    assert row["release_date"] != SENTINEL


@pytest.mark.asyncio
async def test_type4_future_is_blocked_not_sentinel(db):
    session = FakeSession(release_dates=release_dates_payload((4, days_ahead(30))))
    assert await run_filter(session) is False
    (row,) = db.executed
    assert row["release_date"] > time.time()
    assert row["release_date"] != SENTINEL


@pytest.mark.asyncio
async def test_type4_wins_over_old_theatrical(db):
    # a future digital date must still block even if an old theatrical date exists
    session = FakeSession(
        release_dates=release_dates_payload((3, "1981-12-14"), (4, days_ahead(30)))
    )
    assert await run_filter(session) is False


@pytest.mark.asyncio
async def test_watch_providers_present_is_released(db):
    session = FakeSession(providers=(200, {"results": {"US": {}}}))
    assert await run_filter(session) is True
    (row,) = db.executed
    assert row["release_date"] <= time.time()
    assert row["release_date"] != SENTINEL
