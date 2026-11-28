import asyncio
import xml.etree.ElementTree as ET
from urllib.parse import urlsplit

from comet.core.logger import logger
from comet.core.models import settings
from comet.scrapers.base import BaseScraper
from comet.scrapers.helpers.date_queries import build_date_queries
from comet.scrapers.models import ScrapeRequest


PAGE_ATTEMPTS = 2
PAGE_RETRY_DELAY = 0.5


class _PageStatusError(Exception):
    def __init__(self, status):
        super().__init__(f"HTTP {status}")
        self.status = status


class BitmagnetScraper(BaseScraper):
    def __init__(self, manager, session, url: str):
        super().__init__(manager, session, url)

    def parse_items(self, root):
        torrents = []
        for item in root.findall(".//item"):
            try:
                title = item.find("title").text

                size = None
                info_hash = None
                seeders = None

                for attr in item.findall(
                    ".//torznab:attr",
                    {"torznab": "http://torznab.com/schemas/2015/feed"},
                ):
                    attr_name = attr.get("name")
                    attr_value = attr.get("value")

                    if attr_name == "size":
                        size = int(attr_value)
                    elif attr_name == "infohash":
                        info_hash = attr_value
                    elif attr_name == "seeders":
                        seeders = int(attr_value)

                if info_hash is None:
                    continue

                torrents.append(
                    {
                        "title": title,
                        "infoHash": info_hash,
                        "fileIndex": None,
                        "seeders": seeders,
                        "size": size,
                        "tracker": "BitMagnet",
                        "sources": [],
                    }
                )
            except Exception as e:
                logger.warning(f"Error parsing torrent item from BitMagnet: {e}")
                continue
        return torrents

    async def _fetch_page(self, params):
        async with self.session.get(
            f"{self.url}/torznab/api", params=params
        ) as response:
            if response.status != 200:
                raise _PageStatusError(response.status)
            data_text = await response.text()
            if not data_text.strip():
                return []
            root = ET.fromstring(data_text)
            return self.parse_items(root)

    async def scrape_page(
        self, imdb_id, scrape_type, offset, limit, season=None, episode=None
    ):
        """Returns the page's torrents ([] when the page is genuinely empty),
        or None when the page failed twice (a failure is not "end of results")."""
        params = {
            "t": scrape_type,
            "imdbid": imdb_id,
            "offset": offset,
            "limit": limit,
        }
        if season is not None:
            params["season"] = season
        if episode is not None:
            params["ep"] = episode

        reason = None
        for attempt in range(PAGE_ATTEMPTS):
            try:
                return await self._fetch_page(params)
            except ET.ParseError as e:
                reason = f"XML parse error: {e}"
            except _PageStatusError as e:
                reason = f"HTTP {e.status}"
            except Exception as e:
                logger.warning(f"Error scraping BitMagnet page offset={offset}: {e}")
                reason = f"{type(e).__name__}: {e}"

            if attempt + 1 < PAGE_ATTEMPTS:
                await asyncio.sleep(PAGE_RETRY_DELAY)

        logger.warning(
            f"BitMagnet page offset={offset} failed after {PAGE_ATTEMPTS} attempts "
            f"(host={urlsplit(self.url).netloc}, t={scrape_type}, season={season}, "
            f"ep={episode}): {reason}"
        )
        return None

    async def scrape_date_query(self, query: str, limit: int):
        try:
            params = {
                "t": "search",
                "q": query,
                "offset": 0,
                "limit": limit,
            }
            async with self.session.get(
                f"{self.url}/torznab/api", params=params
            ) as response:
                data_text = await response.text()
                if not data_text.strip():
                    return []
                root = ET.fromstring(data_text)
                return self.parse_items(root)
        except ET.ParseError:
            return []
        except Exception as e:
            logger.warning(f"Error scraping BitMagnet date query '{query}': {e}")
            return []

    async def scrape_pages(
        self, imdb_id, scrape_type, limit, season=None, episode=None
    ):
        torrents = []
        batch_size = settings.BITMAGNET_MAX_CONCURRENT_PAGES
        offset = 0

        while True:
            if offset >= settings.BITMAGNET_MAX_OFFSET:
                break

            tasks = []
            for i in range(batch_size):
                current_offset = offset + (i * limit)
                if current_offset >= settings.BITMAGNET_MAX_OFFSET:
                    break
                tasks.append(
                    self.scrape_page(
                        imdb_id, scrape_type, current_offset, limit, season, episode
                    )
                )

            if not tasks:
                break

            results = await asyncio.gather(*tasks)

            should_stop = False
            for batch_results in results:
                if batch_results is None:
                    # Page failed after its retry: keep what the other pages
                    # of this batch returned, but stop paging.
                    should_stop = True
                    continue

                if not batch_results:
                    should_stop = True
                    break

                torrents.extend(batch_results)

                if len(batch_results) < limit:
                    should_stop = True
                    break

            if should_stop:
                break

            offset += batch_size * limit

        return torrents

    async def scrape(self, request: ScrapeRequest):
        limit = 100
        imdb_id = request.media_only_id
        scrape_type = "movie" if request.media_type == "movie" else "tvsearch"
        season = request.season
        episode = request.episode

        # Bitmagnet answers season+ep with torrents tagged with that exact
        # episode only, so season packs never come back. A second, season-only
        # query fetches them; non-matching single episodes in it are dropped
        # later by the regular title-based episode filter in orchestration.
        with_packs = (
            settings.BITMAGNET_SEASON_PACKS
            and request.media_type == "series"
            and season is not None
            and episode is not None
        )
        if with_packs:
            torrents, pack_results = await asyncio.gather(
                self.scrape_pages(imdb_id, scrape_type, limit, season, episode),
                self.scrape_pages(imdb_id, scrape_type, limit, season, None),
            )
            existing_hashes = {t["infoHash"] for t in torrents}
            added = 0
            for torrent in pack_results:
                info_hash = torrent["infoHash"]
                if info_hash not in existing_hashes:
                    existing_hashes.add(info_hash)
                    torrents.append(torrent)
                    added += 1

            if added:
                logger.debug(
                    f"BitMagnet season query added {added} extra torrent(s) for {request.title}"
                )
        else:
            torrents = await self.scrape_pages(
                imdb_id, scrape_type, limit, season, episode
            )

        # Date-based fallback for weekly shows that release as date-named
        # torrents (e.g. WWE SmackDown) instead of S##E##, which the
        # imdb-scoped tvsearch above can't find (bitmagnet's classifier
        # can't attach season/episode to those releases).
        if request.air_date and request.media_type == "series":
            date_queries = build_date_queries(
                request.title, request.air_date, season, episode
            )
            if date_queries:
                existing_hashes = {t["infoHash"] for t in torrents}
                date_results = await asyncio.gather(
                    *[self.scrape_date_query(q, limit) for q in date_queries]
                )

                added = 0
                for batch_results in date_results:
                    for torrent in batch_results:
                        info_hash = torrent["infoHash"]
                        if info_hash not in existing_hashes:
                            existing_hashes.add(info_hash)
                            torrents.append(torrent)
                            added += 1

                if added:
                    logger.debug(
                        f"BitMagnet date fallback added {added} extra torrent(s) for {request.title}"
                    )

        return torrents
