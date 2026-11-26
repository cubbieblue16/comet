"""EpisodeIndexService.has_season_data runs the real query against a throwaway
sqlite database (see conftest.py for the env bootstrap)."""

import pytest
import pytest_asyncio

from comet.core.models import database
from comet.metadata.episode_index import EpisodeIndexService

CREATE_TABLE = """
CREATE TABLE series_episode_index (
    series_id TEXT NOT NULL,
    season INTEGER NOT NULL,
    episode INTEGER NOT NULL,
    air_date TEXT,
    updated_at REAL NOT NULL,
    PRIMARY KEY (series_id, season, episode)
)
"""


@pytest_asyncio.fixture
async def index():
    await database.connect()
    await database.execute("DROP TABLE IF EXISTS series_episode_index")
    await database.execute(CREATE_TABLE)
    await database.execute(
        "INSERT INTO series_episode_index VALUES "
        "('tt0000001', 1, 10, '2020-01-01', 1.0)"
    )
    yield EpisodeIndexService(session=None)
    await database.execute("DROP TABLE IF EXISTS series_episode_index")
    await database.disconnect()


@pytest.mark.asyncio
async def test_known_season_is_reported(index):
    assert await index.has_season_data("tt0000001", 1) is True


@pytest.mark.asyncio
async def test_unknown_season_or_series_is_not_reported(index):
    assert await index.has_season_data("tt0000001", 2) is False
    assert await index.has_season_data("tt9999999", 1) is False
