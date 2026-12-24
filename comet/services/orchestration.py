import asyncio
from datetime import date as _date

import orjson
from RTN import DefaultRanking, ParsedData

from comet.core.execution import get_executor
from comet.core.logger import logger
from comet.core.models import CometSettingsModel, database, settings
from comet.scrapers.manager import scraper_manager
from comet.scrapers.models import ScrapeRequest
from comet.services.debrid_cache import schedule_background_write
from comet.services.filtering import (exact_title_keys, filter_worker,
                                      has_exact_title,
                                      is_later_year_other_title,
                                      movie_title_keys)
from comet.services import identity as identity_module
from comet.services.identity import (IdentityGate, NewShowYearGate,
                                     RemakeGate)
from comet.services.ranking import rank_worker
from comet.services.torrent_manager import torrent_update_queue
from comet.utils.media_ids import normalize_cache_media_ids
from comet.utils.parsing import ensure_multi_language, parsed_matches_target
from comet.utils.torrent_cache import (build_torrent_cache_where,
                                       normalize_search_params)


class TorrentManager:
    def __init__(
        self,
        media_type: str,
        media_full_id: str,
        media_only_id: str,
        title: str,
        year: int,
        year_end: int,
        season: int,
        episode: int,
        aliases: dict,
        remove_adult_content: bool,
        is_kitsu: bool = False,
        context: str = "live",
        search_episode: int | None = None,
        search_season: int | None = None,
        cache_media_ids: list[str] | None = None,
        target_air_date: str | None = None,
        reject_unknown_episode_files: bool = False,
        date_resolver=None,
    ):
        self.media_type = media_type
        self.media_id = media_full_id
        self.media_only_id = media_only_id
        self.title = title
        self.year = year
        self.year_end = year_end
        self.season = season
        self.episode = episode
        search = normalize_search_params(season, episode, search_season, search_episode)
        self.search_episode = search.episode
        self.search_season = search.season
        self.aliases = aliases
        self.remove_adult_content = remove_adult_content
        self.is_kitsu = is_kitsu
        self.context = context

        self.cache_media_ids = normalize_cache_media_ids(
            self.media_only_id, cache_media_ids
        )
        self.target_air_date = target_air_date
        self.reject_unknown_episode_files = reject_unknown_episode_files

        self.date_resolver = date_resolver

        self.identity_gate = IdentityGate(
            title, aliases, media_only_id, media_type, is_kitsu
        )
        # the debrid layer reaches this request's gate through the context
        identity_module.current_gate.set(self.identity_gate)
        self.remake_gate = RemakeGate(
            title, aliases, year, year_end, media_only_id, media_type
        )
        self.new_show_year_gate = NewShowYearGate(
            title, year, year_end, media_only_id, media_type
        )

        self.seen_hashes = set()
        self.torrents = {}
        self.ready_to_cache = []
        self.ranked_torrents = {}
        self.primary_cached = False

    async def _identity_filter(self, torrents: list) -> list:
        """Drop releases positively identified as another series (fail open)."""
        try:
            return await self.identity_gate.filter(torrents)
        except Exception as exc:
            logger.warning(f"Identity gate error, keeping all torrents: {exc!r}")
            return torrents

    async def _remake_filter(self, torrents: list) -> list:
        """Drop releases of a later movie with the same title (fail open)."""
        try:
            return await self.remake_gate.filter(torrents)
        except Exception as exc:
            logger.warning(f"Remake gate error, keeping all torrents: {exc!r}")
            return torrents

    async def filter_account_torrents(self, account_torrents: dict) -> dict:
        """Debrid account torrents (info_hash -> torrent) minus remakes."""
        found = list(account_torrents.values())
        kept = {id(t) for t in await self._remake_filter(found)}
        return {h: t for h, t in account_torrents.items() if id(t) in kept}

    def _matches_requested_scope(
        self,
        parsed: ParsedData,
        *,
        reject_unknown_override: bool | None = None,
    ) -> bool:
        reject_unknown = (
            self.reject_unknown_episode_files
            if reject_unknown_override is None
            else reject_unknown_override
        )
        return parsed_matches_target(
            parsed,
            self.search_season,
            self.search_episode,
            target_air_date=self.target_air_date,
            reject_unknown_episode_files=reject_unknown,
        )

    async def scrape_torrents(
        self,
    ):
        identity_module.current_gate.set(self.identity_gate)
        # Reuse the air date already resolved by EpisodeIndexService upstream
        # to avoid duplicate TMDB API calls via DateEpisodeResolver.
        air_date = self.target_air_date
        if (
            air_date is None
            and self.date_resolver
            and self.media_only_id
            and self.search_season is not None
            and self.search_episode is not None
        ):
            air_date = await self.date_resolver.get_air_date(
                self.media_only_id, self.search_season, self.search_episode
            )
            # Filtering decisions (_matches_requested_scope and the
            # reject_unknown overrides below) read self.target_air_date —
            # store the fallback result or date-named torrents get rejected.
            if air_date is not None:
                self.target_air_date = air_date

        request = ScrapeRequest(
            media_type=self.media_type,
            media_id=self.media_id,
            media_only_id=self.media_only_id,
            title=self.title,
            year=self.year,
            year_end=self.year_end,
            season=self.search_season,
            episode=self.search_episode,
            air_date=air_date,
            context=self.context,
        )

        async for scraper_name, results in scraper_manager.scrape_all(request):
            await self.filter_manager(scraper_name, results)

        schedule_background_write(self.cache_torrents(), name="cache-torrents")

        for torrent in self.ready_to_cache:
            # Permissive mode: never reject unknown episode files
            # Date-based fallback: relax for shows with air dates (WWE etc)
            if settings.PERMISSIVE_EPISODE_MATCHING:
                reject_override = False
            elif self.target_air_date:
                reject_override = False
            else:
                reject_override = None
            if not self._matches_requested_scope(
                torrent["parsed"], reject_unknown_override=reject_override
            ):
                continue

            info_hash = torrent["infoHash"]
            self.torrents[info_hash] = {
                "fileIndex": torrent["fileIndex"],
                "title": torrent["title"],
                "seeders": torrent["seeders"],
                "size": torrent["size"],
                "tracker": torrent["tracker"],
                "sources": torrent["sources"],
                "parsed": torrent["parsed"],
            }

    async def _fetch_cached_rows(self, media_id: str):
        where_clause, params = build_torrent_cache_where(
            media_id, self.search_season, self.search_episode
        )
        query = (
            "SELECT info_hash, file_index, title, seeders, size, tracker, sources_json, parsed_json, episode, updated_at "
            + where_clause
        )
        return await database.fetch_all(query, params)

    async def get_cached_torrents(self):
        identity_module.current_gate.set(self.identity_gate)
        rows = []
        for cache_media_id in self.cache_media_ids:
            cache_rows = await self._fetch_cached_rows(cache_media_id)
            if cache_rows and cache_media_id == self.media_only_id:
                self.primary_cached = True
            rows.extend(cache_rows)

        if rows:
            best_rows = {}

            def row_priority(row):
                exact_episode_match = (
                    self.search_episode is not None
                    and row["episode"] == self.search_episode
                )
                has_episode_scope = row["episode"] is not None
                has_file_index = row["file_index"] is not None
                has_specific_title = bool(row["title"])
                updated_at = row["updated_at"] or 0
                return (
                    exact_episode_match,
                    has_episode_scope,
                    has_file_index,
                    has_specific_title,
                    updated_at,
                )

            for row in rows:
                info_hash = row["info_hash"]
                current = best_rows.get(info_hash)
                if current is None or row_priority(row) > row_priority(current):
                    best_rows[info_hash] = row

            rows = list(best_rows.values())

        # Rows stored before the later-year gate existed (see filtering.py).
        later_year_title_keys = (
            movie_title_keys(self.title, self.aliases)
            if settings.MOVIE_LATER_YEAR_GATE and self.media_type == "movie"
            else frozenset()
        )

        require_new_show_year = (
            await self.new_show_year_gate.required() if rows else True
        )
        new_show_title_keys = exact_title_keys(self.title, self.aliases)

        loaded = {}
        for row in rows:
            parsed_data = ParsedData(**orjson.loads(row["parsed_json"]))
            ensure_multi_language(parsed_data)

            target_season = self.search_season
            if (
                target_season is not None
                and parsed_data.seasons
                and target_season not in parsed_data.seasons
            ):
                continue

            if settings.PERMISSIVE_EPISODE_MATCHING:
                reject_override = False
            elif self.target_air_date:
                reject_override = False
            else:
                reject_override = (
                    True
                    if self.reject_unknown_episode_files and self.search_episode is not None
                    else None
                )
            if not self._matches_requested_scope(
                parsed_data, reject_unknown_override=reject_override
            ):
                continue

            # Reboot/revival protection: reject cached torrents without a year
            # for brand-new SINGLE-WORD-titled series (same logic as
            # filter_worker).  Multi-word titles are disambiguated by the
            # alias match upstream, so the year gate would be over-broad.
            if (
                self.year
                and not parsed_data.year
                and not self.year_end
                and self.media_type == "series"
                and self.year >= _date.today().year - 1
                and len(self.title.split()) <= 1
                # lifted requirement: only the exact title or an alias
                and (
                    require_new_show_year
                    or not has_exact_title(
                        parsed_data.parsed_title, new_show_title_keys
                    )
                )
            ):
                continue

            if later_year_title_keys and is_later_year_other_title(
                self.media_type,
                self.year,
                self.year_end,
                later_year_title_keys,
                row["title"],
                parsed_data.parsed_title,
                parsed_data.year,
            ):
                continue

            # a stored file of an episode request that is an extra (deleted
            # scene, featurette...) is never the episode
            if (
                settings.SKIP_EXTRA_FILES
                and self.search_episode is not None
                and row["file_index"] is not None
                and identity_module.is_extra_file(row["title"])
            ):
                continue

            info_hash = row["info_hash"]
            loaded[info_hash] = {
                "fileIndex": row["file_index"],
                "title": row["title"],
                "seeders": row["seeders"],
                "size": row["size"],
                "tracker": row["tracker"],
                "sources": orjson.loads(row["sources_json"]),
                "parsed": parsed_data,
            }

        # Rows stored before the gates existed may belong to another series or
        # to a remake of the movie.
        candidates = await self._remake_filter(list(loaded.values()))
        kept = {id(t) for t in await self._identity_filter(candidates)}
        for info_hash, torrent in loaded.items():
            if id(torrent) in kept:
                self.torrents[info_hash] = torrent

    def _append_cache_file_infos(self, file_infos: list[dict], torrent: dict):
        parsed = torrent["parsed"]
        cache_seasons = parsed.seasons or [
            self.search_season if self.search_season is not None else self.season
        ]
        parsed_episodes = parsed.episodes or [None]

        if self.reject_unknown_episode_files and self.search_episode is not None:
            if not self._matches_requested_scope(parsed, reject_unknown_override=True):
                return

            cache_seasons = [self.search_season]
            parsed_episodes = [self.search_episode]

        episode = None if len(parsed_episodes) > 1 else parsed_episodes[0]
        info_hash = torrent["infoHash"]
        file_index = torrent["fileIndex"]
        title = torrent["title"]
        size = torrent["size"]
        seeders = torrent["seeders"]
        tracker = torrent["tracker"]
        sources = torrent["sources"]

        for season in cache_seasons:
            file_infos.append(
                {
                    "info_hash": info_hash,
                    "index": file_index,
                    "title": title,
                    "size": size,
                    "season": season,
                    "episode": episode,
                    "parsed": parsed,
                    "seeders": seeders,
                    "tracker": tracker,
                    "sources": sources,
                }
            )

    async def cache_torrents(self):
        file_infos = []
        for torrent in self.ready_to_cache:
            self._append_cache_file_infos(file_infos, torrent)

        if file_infos:
            await torrent_update_queue.add_torrent_infos(file_infos, self.media_only_id)

    async def filter_manager(self, scraper_name: str, torrents: list):
        if len(torrents) == 0:
            logger.log("SCRAPER", f"Scraper {scraper_name} found 0 torrents.")
            return

        new_torrents = [
            torrent
            for torrent in torrents
            if (torrent["infoHash"], torrent["title"]) not in self.seen_hashes
        ]

        self.seen_hashes.update(
            (torrent["infoHash"], torrent["title"]) for torrent in new_torrents
        )

        logger.log(
            "SCRAPER",
            f"Scraper {scraper_name} found {len(torrents)} torrents, {len(new_torrents)} new.",
        )

        if not new_torrents:
            return

        require_new_show_year = await self.new_show_year_gate.required()
        loop = asyncio.get_running_loop()
        chunk_size = 20
        tasks = [
            loop.run_in_executor(
                get_executor(),
                filter_worker,
                new_torrents[i : i + chunk_size],
                self.title,
                self.year,
                self.year_end,
                self.media_type,
                self.aliases,
                self.remove_adult_content,
                require_new_show_year,
            )
            for i in range(0, len(new_torrents), chunk_size)
        ]
        results = await asyncio.gather(*tasks)
        passed = [torrent for result in results for torrent in result]
        # Drop releases positively identified as another series (or a movie
        # remake) before they are cached or served. Fails open (see
        # comet/services/identity.py).
        passed = await self._remake_filter(passed)
        self.ready_to_cache.extend(await self._identity_filter(passed))

    async def rank_torrents(
        self,
        rtn_settings: CometSettingsModel,
        rtn_ranking: DefaultRanking,
        max_results_per_resolution: int,
        max_size: int,
        remove_trash: int,
    ):
        loop = asyncio.get_running_loop()
        self.ranked_torrents = await loop.run_in_executor(
            get_executor(),
            rank_worker,
            self.torrents,
            rtn_settings,
            rtn_ranking,
            max_results_per_resolution,
            max_size,
            remove_trash,
        )
