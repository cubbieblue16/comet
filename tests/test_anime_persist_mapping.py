"""AnimeMapper._persist_mapping must bind a scalar provider_id even when the
Fribb feed gives imdb_id as a list (multi-season entries); asyncpg rejects a
list for a text parameter."""

from contextlib import asynccontextmanager

import pytest

from comet.services import anime
from comet.services.anime import AnimeMapper


class _FakeDatabase:
    def __init__(self):
        self.id_rows = []

    @asynccontextmanager
    async def transaction(self):
        yield

    async def execute(self, query, values=None):
        return None

    async def execute_many(self, query, rows):
        if "anime_ids" in query:
            self.id_rows.extend(dict(r) for r in rows)


def _anime_list():
    return [{"sources": ["https://kitsu.app/anime/1234"]}]


@pytest.fixture
def fake_db(monkeypatch):
    db = _FakeDatabase()
    monkeypatch.setattr(anime, "database", db)
    return db


def _imdb_rows(db):
    return [r for r in db.id_rows if r["provider"] == "imdb"]


@pytest.mark.asyncio
async def test_list_imdb_id_is_expanded_to_scalar_rows(fake_db):
    fribb = [{"kitsu_id": 1234, "imdb_id": ["tt0286390", "tt0286391"]}]
    await AnimeMapper()._persist_mapping(_anime_list(), fribb)
    rows = _imdb_rows(fake_db)
    assert [r["provider_id"] for r in rows] == ["tt0286390", "tt0286391"]
    assert all(isinstance(r["provider_id"], str) for r in rows)


@pytest.mark.asyncio
async def test_scalar_imdb_id_still_works(fake_db):
    fribb = [{"kitsu_id": 1234, "imdb_id": "tt0286390"}]
    await AnimeMapper()._persist_mapping(_anime_list(), fribb)
    assert [r["provider_id"] for r in _imdb_rows(fake_db)] == ["tt0286390"]


@pytest.mark.asyncio
async def test_empty_list_imdb_id_is_skipped(fake_db):
    fribb = [{"kitsu_id": 1234, "imdb_id": []}]
    await AnimeMapper()._persist_mapping(_anime_list(), fribb)
    assert _imdb_rows(fake_db) == []
