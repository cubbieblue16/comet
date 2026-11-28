import asyncio
import pickle
import time
from collections import OrderedDict
from urllib.parse import quote, unquote

import aiohttp
from RTN import normalize_title, parse, title_match

from comet.core import execution
from comet.core.execution import get_executor
from comet.core.logger import logger
from comet.core.models import settings
from comet.debrid.exceptions import DebridAuthError, DebridLinkGenerationError
from comet.metadata.episode_index import EpisodeIndexService
from comet.services.debrid_cache import schedule_cache_availability
from comet.services.filtering import quick_alias_match
from comet.services.identity import clean_availability_files, is_extra_file
from comet.services.torrent_manager import torrent_update_queue
from comet.utils.parsing import (ensure_multi_language, is_video,
                                 match_parsed_episode_target, parse_media_id)


# Cache of positive premium verdicts: "{store}:{token}" -> expiry timestamp.
# Avoids a GET /user on every get_availability() call during a binge.
_PREMIUM_CACHE: dict[str, float] = {}


def batch_parse(filenames):
    parsed_results = [parse(f) for f in filenames]
    for parsed in parsed_results:
        ensure_multi_language(parsed)
    return parsed_results


# Bounded LRU of file name -> pickled ParsedData. Pack-heavy series requests
# re-parse the same names (within one request and again for the next episode),
# and RTN's native parse is ~93% of the parse phase. The blobs are pickles, the
# same transport the process pool already uses, so every caller still gets its
# own fresh ParsedData and a mutation can never leak between files or requests.
_PARSE_CACHE_MAX = 30000
_PARSE_CACHE: OrderedDict[str, bytes] = OrderedDict()

# Cold lists with at least this many unseen names are split across the process
# pool workers instead of going to one worker as a single batch.
_PARSE_PARALLEL_MIN = 64


def _split_for_workers(names: list[str], workers: int) -> list[list[str]]:
    """Up to `workers` contiguous, near-equal, non-empty chunks, in order."""
    parts = min(workers, len(names))
    size, extra = divmod(len(names), parts)
    chunks, start = [], 0
    for i in range(parts):
        end = start + size + (1 if i < extra else 0)
        chunks.append(names[start:end])
        start = end
    return chunks


async def parse_filenames(filenames: list[str]) -> list:
    """Same result as batch_parse(filenames), parsing each distinct name once."""
    blobs: dict[str, bytes] = {}
    missing: list[str] = []
    for name in filenames:
        if name in blobs:
            continue
        blob = _PARSE_CACHE.get(name)
        if blob is None:
            blobs[name] = b""
            missing.append(name)
        else:
            blobs[name] = blob
            _PARSE_CACHE.move_to_end(name)

    if missing:
        loop = asyncio.get_running_loop()
        executor = get_executor()
        workers = execution.max_workers or 1
        if (
            executor is not None
            and workers > 1
            and len(missing) >= _PARSE_PARALLEL_MIN
        ):
            parts = await asyncio.gather(
                *(
                    loop.run_in_executor(executor, batch_parse, chunk)
                    for chunk in _split_for_workers(missing, workers)
                )
            )
            parsed_missing = [parsed for part in parts for parsed in part]
        else:
            parsed_missing = await loop.run_in_executor(
                executor, batch_parse, missing
            )
        for name, parsed in zip(missing, parsed_missing):
            blob = pickle.dumps(parsed, protocol=pickle.HIGHEST_PROTOCOL)
            blobs[name] = blob
            _PARSE_CACHE[name] = blob
        while len(_PARSE_CACHE) > _PARSE_CACHE_MAX:
            _PARSE_CACHE.popitem(last=False)

    return [pickle.loads(blobs[name]) for name in filenames]


def split_answered_chunks(chunks: list[list[str]], responses: list):
    """Split per-chunk check responses into answered items and unanswered hashes.

    A chunk whose request failed (None response or no "data" payload) was
    never answered — its hashes must not be treated as "asked and not
    cached", or they'd be persisted as negative verdicts and suppress the
    corrective live re-check for the whole negative TTL.
    """
    availability = []
    unanswered_hashes: set[str] = set()
    for chunk, response in zip(chunks, responses):
        if response and "data" in response:
            availability.append(response["data"]["items"])
        else:
            unanswered_hashes.update(chunk)
    return availability, unanswered_hashes


class StremThru:
    _MAGNET_READY_STATUSES: frozenset[str] = frozenset({"cached", "downloaded"})
    _MAGNET_PENDING_STATUSES: frozenset[str] = frozenset(
        {"queued", "downloading", "processing", "uploading"}
    )
    _MAGNET_INVALID_STATUSES: frozenset[str] = frozenset({"failed", "invalid"})

    def __init__(
        self,
        session: aiohttp.ClientSession,
        video_id: str,
        media_only_id: str,
        token: str,
        ip: str,
    ):
        store, token = self.parse_store_creds(token)

        self.session = session
        self.base_url = f"{settings.STREMTHRU_URL}/v0/store"
        self.store_name = store
        self.store_token = token
        self.client_ip = ip
        self.sid = video_id
        self.media_only_id = media_only_id

    def parse_store_creds(self, token: str):
        if ":" in token:
            parts = token.split(":", 1)
            return parts[0], parts[1]

        return token, ""

    def _headers(self):
        return {
            "X-StremThru-Store-Name": self.store_name,
            "X-StremThru-Store-Authorization": f"Bearer {self.store_token}",
            "User-Agent": "comet",
        }

    @staticmethod
    def _extract_upstream_error_code(upstream_error: dict | None) -> str | None:
        if not isinstance(upstream_error, dict):
            return None
        return upstream_error.get("code") or upstream_error.get("error")

    def _requested_episode_scope(self) -> tuple[str | None, int | None, int | None]:
        if not isinstance(self.sid, str) or ":" not in self.sid:
            return None, None, None
        series_id, season, episode = parse_media_id("series", self.sid)
        return series_id, season, episode

    @staticmethod
    def _strict_episode_match(
        parsed,
        season: int,
        episode: int,
        target_air_date: str | None,
    ) -> bool:
        return match_parsed_episode_target(
            parsed,
            season,
            episode,
            target_air_date=target_air_date,
            reject_unknown_episode_files=True,
        )

    async def _episode_request_context(
        self,
        series_id: str | None,
        season: int | None,
        episode: int | None,
        target_air_date: str | None = None,
    ) -> tuple[bool, int | None, int | None, str | None]:
        is_episode_request = (
            isinstance(series_id, str)
            and series_id.startswith("tt")
            and season is not None
            and episode is not None
        )
        if not is_episode_request:
            return False, season, episode, None

        if target_air_date is None:
            target_air_date = await EpisodeIndexService(
                self.session
            ).get_target_air_date(series_id, season, episode)
        return True, season, episode, target_air_date

    async def _post_store_json(self, endpoint: str, payload: dict, action: str) -> dict:
        response = await self.session.post(
            f"{self.base_url}{endpoint}",
            json=payload,
            headers=self._headers(),
        )

        try:
            data = await response.json(content_type=None)
        except Exception as exc:
            raise DebridLinkGenerationError(
                self.store_name,
                f"{self.store_name}: Failed to {action}.",
                payload={
                    "status_code": response.status,
                    "raw": await response.text(),
                },
            ) from exc

        if isinstance(data, dict):
            error = data.get("error")
            if isinstance(error, dict):
                upstream = error.get("__upstream_cause__")
                message = error.get("message")
                if not message and isinstance(upstream, dict):
                    message = upstream.get("detail") or upstream.get("message")

                raise DebridLinkGenerationError(
                    self.store_name,
                    message or f"{self.store_name}: Failed to {action}.",
                    error_code=error.get("code"),
                    upstream_error_code=self._extract_upstream_error_code(upstream),
                    payload=data,
                )
            elif error:
                raise DebridLinkGenerationError(
                    self.store_name,
                    str(error)
                    if isinstance(error, str)
                    else f"{self.store_name}: Failed to {action}.",
                    payload=data,
                )

            if response.status < 400:
                return data

        raise DebridLinkGenerationError(
            self.store_name,
            f"{self.store_name}: Failed to {action}.",
            payload={"response": data, "status_code": response.status},
        )

    async def check_premium(self):
        cache_key = f"{self.store_name}:{self.store_token}"
        cached_until = _PREMIUM_CACHE.get(cache_key)
        if cached_until is not None and cached_until > time.time():
            return

        try:
            response = await self.session.get(
                f"{self.base_url}/user?client_ip={self.client_ip}",
                headers=self._headers(),
            )
            user = await response.json()

            if "data" not in user:
                raise DebridAuthError(
                    self.store_name,
                    f"{self.store_name}: Invalid API key.\nPlease check your configuration.",
                )

            if user["data"]["subscription_status"] != "premium":
                raise DebridAuthError(
                    self.store_name,
                    f"{self.store_name}: No active subscription.\nPlease renew your debrid account.",
                )
        except DebridAuthError:
            raise
        except Exception as e:
            raise DebridAuthError(
                self.store_name,
                f"{self.store_name}: Failed to check account status.\n{e}",
            )

        # Cache only the positive verdict; auth failures above re-check every time.
        _PREMIUM_CACHE[cache_key] = time.time() + settings.STREMTHRU_PREMIUM_CACHE_TTL

    async def get_instant(self, magnets: list, timings: dict | None = None):
        # `timings` is a per-call holder for diagnostics only; it never
        # changes the return value.
        t0 = time.perf_counter()
        try:
            url = f"{self.base_url}/magnets/check?magnet={','.join(magnets)}&client_ip={self.client_ip}&sid={self.sid}"
            magnet = await self.session.get(url, headers=self._headers())
            t1 = time.perf_counter()
            # read() caches the body on the response; json() below then
            # decodes that same cached body exactly as before.
            body = await magnet.read()
            t2 = time.perf_counter()
            result = await magnet.json()
            if timings is not None:
                t3 = time.perf_counter()
                timings["http"] = max(timings.get("http", 0.0), t1 - t0)
                timings["body"] = max(timings.get("body", 0.0), t2 - t1)
                timings["json"] = max(timings.get("json", 0.0), t3 - t2)
                timings["bytes"] = timings.get("bytes", 0) + len(body)
            return result
        except Exception as e:
            logger.warning(
                f"Exception while checking hash instant availability on {self.store_name}: {e}"
            )

    async def list_magnets(self, limit: int = 500, offset: int = 0):
        try:
            response = await self.session.get(
                f"{self.base_url}/magnets?limit={limit}&offset={offset}&client_ip={self.client_ip}",
                headers=self._headers(),
            )
            payload = await response.json()
            data = payload["data"]
            return data["items"], int(data["total_items"])
        except Exception as e:
            logger.warning(
                f"Exception while listing account magnets on {self.store_name}: {e}"
            )
            return None, 0

    async def get_availability(
        self,
        torrent_hashes: list,
        seeders_map: dict,
        tracker_map: dict,
        sources_map: dict,
        target_air_date: str | None = None,
    ):
        t_start = time.perf_counter()
        await self.check_premium()
        t_premium = time.perf_counter() - t_start

        chunk_size = 500
        chunks = [
            torrent_hashes[i : i + chunk_size]
            for i in range(0, len(torrent_hashes), chunk_size)
        ]

        http_timings: dict = {}
        tasks = []
        for chunk in chunks:
            tasks.append(self.get_instant(chunk, http_timings))

        t_request_start = time.perf_counter()
        responses = await asyncio.gather(*tasks)
        t_request = time.perf_counter() - t_request_start

        availability, unanswered_hashes = split_answered_chunks(chunks, responses)
        if unanswered_hashes:
            logger.warning(
                f"{self.store_name}: {len(unanswered_hashes)} hashes in failed "
                f"availability chunks — excluded from negative-verdict caching"
            )

        is_offcloud = self.store_name == "offcloud"
        requested_series_id, requested_season, requested_episode = (
            self._requested_episode_scope()
        )
        (
            is_episode_request,
            requested_season,
            requested_episode,
            target_air_date,
        ) = await self._episode_request_context(
            requested_series_id,
            requested_season,
            requested_episode,
            target_air_date=target_air_date,
        )

        filenames_to_parse = []
        files_total = 0
        if not is_offcloud:
            for result in availability:
                for torrent in result:
                    if torrent["status"] != "cached":
                        continue
                    files_total += len(torrent["files"])
                    for file in torrent["files"]:
                        filename = file["name"].split("/")[-1]
                        if not is_video(filename) or "sample" in filename.lower():
                            continue
                        filenames_to_parse.append(filename)

        parsed_iter = iter([])
        t_parse = 0.0
        if filenames_to_parse:
            t_parse_start = time.perf_counter()
            parsed_results = await parse_filenames(filenames_to_parse)
            t_parse = time.perf_counter() - t_parse_start
            parsed_iter = iter(parsed_results)

        files = []
        cached_count = 0
        t_queue = 0.0
        t_match_start = time.perf_counter()
        for result in availability:
            for torrent in result:
                if torrent["status"] != "cached":
                    continue

                cached_count += 1
                hash = torrent["hash"]
                seeders = seeders_map.get(hash, 0)
                tracker = tracker_map.get(hash, "")
                sources = sources_map.get(hash, [])

                if is_offcloud:
                    if is_episode_request:
                        # Strict matching for episode requests: offcloud does not expose
                        # per-file metadata here, so we cannot map a specific episode.
                        continue
                    file_info = {
                        "info_hash": hash,
                        "index": None,
                        "title": None,
                        "size": None,
                        "season": None,
                        "episode": None,
                        "parsed": None,
                    }

                    files.append(file_info)
                else:
                    for file in torrent["files"]:
                        filename = file["name"].split("/")[-1]

                        if not is_video(filename) or "sample" in filename.lower():
                            continue

                        filename_parsed = next(parsed_iter)
                        if (
                            is_episode_request
                            and settings.SKIP_EXTRA_FILES
                            and is_extra_file(file["name"])
                        ):
                            continue

                        parsed_season = (
                            filename_parsed.seasons[0]
                            if filename_parsed.seasons
                            else None
                        )
                        parsed_episode = (
                            filename_parsed.episodes[0]
                            if filename_parsed.episodes
                            else None
                        )

                        if is_episode_request:
                            if not self._strict_episode_match(
                                filename_parsed,
                                requested_season,
                                requested_episode,
                                target_air_date,
                            ):
                                continue
                            season = requested_season
                            episode = requested_episode
                        else:
                            season = parsed_season
                            episode = parsed_episode

                        index = file["index"] if file["index"] != -1 else None
                        size = file["size"] if file["size"] != -1 else None

                        file_info = {
                            "info_hash": hash,
                            "index": index,
                            "title": filename,
                            "size": size,
                            "season": season,
                            "episode": episode,
                            "parsed": filename_parsed,
                            "seeders": seeders,
                            "tracker": tracker,
                            "sources": sources,
                        }

                        files.append(file_info)

        # Files whose own name belongs to another show are neither returned nor
        # written to the torrent cache (fail open; own 2 s budget).
        if not is_offcloud:
            files = await clean_availability_files(files, is_episode_request)
            for file_info in files:
                t_queue_start = time.perf_counter()
                await torrent_update_queue.add_torrent_info(
                    file_info, self.media_only_id
                )
                t_queue += time.perf_counter() - t_queue_start

        t_match = time.perf_counter() - t_match_start

        logger.log(
            "SCRAPER",
            f"{self.store_name}: Found {cached_count} cached torrents with {len(files)} valid files",
        )
        logger.log(
            "SCRAPER",
            f"{self.store_name}: Availability timing sid={self.sid} "
            f"hashes={len(torrent_hashes)} chunks={len(chunks)} "
            f"premium={t_premium:.2f}s request={t_request:.2f}s "
            f"http={http_timings.get('http', 0.0):.2f}s "
            f"body={http_timings.get('body', 0.0):.2f}s "
            f"json={http_timings.get('json', 0.0):.2f}s "
            f"bytes={http_timings.get('bytes', 0)} cached={cached_count} "
            f"files_total={files_total} videos={len(filenames_to_parse)} "
            f"parse={t_parse:.2f}s match={t_match:.2f}s queue={t_queue:.2f}s "
            f"total={time.perf_counter() - t_start:.2f}s",
        )
        return files, unanswered_hashes

    async def generate_download_link(
        self,
        hash: str,
        index: str,
        name: str,
        torrent_name: str,
        season: int,
        episode: int,
        sources: list = None,
        aliases: dict = None,
    ):
        """
        Smart file selection algorithm with scoring system.

        Priority order (highest to lowest):
        1. Exact season + episode match with single episode file (+1000)
        2. Exact season + episode match with multi-episode file (+500)
        3. Episode match without season info (+200)
        4. Exact filename match with requested torrent_name (+100)
        5. Title alias match (+50)
        6. Index match from original selection (+25)
        7. Fallback: largest video file (+file_size as tiebreaker)
        """
        try:
            magnet_uri = f"magnet:?xt=urn:btih:{hash}&dn={quote(torrent_name)}"

            if sources:
                for source in sources:
                    magnet_uri += f"&tr={quote(source, safe='')}"

            magnet = await self._post_store_json(
                f"/magnets?client_ip={self.client_ip}",
                {"magnet": magnet_uri},
                "add torrent to store",
            )

            magnet_data = magnet.get("data", {})
            magnet_status = magnet_data.get("status", "")

            if magnet_status in self._MAGNET_PENDING_STATUSES:
                raise DebridLinkGenerationError(
                    self.store_name,
                    f"{self.store_name}: Media is not cached yet (status: {magnet_status}).",
                    upstream_error_code="MEDIA_NOT_CACHED_YET",
                    payload={"status": magnet_status, "data": magnet_data},
                )
            if magnet_status in self._MAGNET_INVALID_STATUSES:
                raise DebridLinkGenerationError(
                    self.store_name,
                    f"{self.store_name}: Torrent cannot be processed (status: {magnet_status}).",
                    upstream_error_code="STORE_MAGNET_INVALID",
                    payload={"status": magnet_status, "data": magnet_data},
                )
            if magnet_status not in self._MAGNET_READY_STATUSES:
                logger.warning(
                    f"Unrecognized magnet status '{magnet_status}' for {hash} on {self.store_name}"
                )
                return

            name = unquote(name)
            torrent_name = unquote(torrent_name)

            aliases = aliases or {}
            ez_aliases = aliases.get("ez", [])
            if ez_aliases:
                ez_aliases_normalized = [normalize_title(a) for a in ez_aliases]

            debrid_files = magnet_data.get("files", [])

            # Filter to video files only, excluding samples
            video_files = []
            filenames_to_parse = []
            for file in debrid_files:
                filename = file["name"]
                filename_lower = filename.lower()

                if "sample" in filename_lower:
                    continue
                if not is_video(filename):
                    continue

                video_files.append(file)
                filenames_to_parse.append(filename)

            if not video_files:
                logger.warning(f"No video files found in torrent {hash}")
                return

            loop = asyncio.get_running_loop()
            parsed_results = await loop.run_in_executor(
                get_executor(), batch_parse, filenames_to_parse
            )

            scored_files = []
            (
                is_episode_request,
                season,
                episode,
                target_air_date,
            ) = await self._episode_request_context(self.media_only_id, season, episode)

            for file, filename, parsed in zip(
                video_files, filenames_to_parse, parsed_results
            ):
                file_index = file["index"] if file.get("index", -1) != -1 else None
                file_size = file["size"] if file.get("size", -1) != -1 else 0
                file_link = file.get("link")

                if not file_link:
                    continue

                file_season = parsed.seasons[0] if parsed.seasons else None
                file_episode = parsed.episodes[0] if parsed.episodes else None

                if is_episode_request:
                    if not self._strict_episode_match(
                        parsed,
                        season,
                        episode,
                        target_air_date,
                    ):
                        continue
                    file_season = season
                    file_episode = episode

                # Calculate score
                score = 0
                match_reason = []

                # Season + Episode matching (highest priority)
                if season is not None and episode is not None:
                    season_matches = (not parsed.seasons) or (season in parsed.seasons)
                    episode_matches = parsed.episodes and episode in parsed.episodes

                    if season_matches and episode_matches:
                        if len(parsed.episodes) == 1:
                            score += 1000  # Perfect single episode match
                            match_reason.append("exact_episode")
                        else:
                            score += 500  # Multi-episode file containing our episode
                            match_reason.append("multi_episode")
                    elif episode_matches:
                        score += 200  # Episode matches but season doesn't
                        match_reason.append("episode_only")

                # Exact filename match
                if filename == torrent_name:
                    score += 100
                    match_reason.append("exact_name")

                # Title/alias matching
                if parsed.parsed_title:
                    # Quick alias match first
                    if ez_aliases and quick_alias_match(
                        normalize_title(filename), ez_aliases_normalized
                    ):
                        score += 50
                        match_reason.append("alias")
                    elif title_match(name, parsed.parsed_title, aliases=aliases):
                        score += 50
                        match_reason.append("title")

                # Index match from original selection
                if file_index is not None and str(file_index) == str(index):
                    score += 25
                    match_reason.append("index")

                # Use file size as tiebreaker (larger files preferred)
                # Normalize to 0-10 range to not overwhelm other scores
                size_score = min(
                    file_size / (10 * 1024 * 1024 * 1024), 10
                )  # Cap at 10GB
                score += size_score

                enriched_file = {
                    "index": file_index,
                    "title": filename,
                    "size": file_size if file_size > 0 else None,
                    "season": file_season,
                    "episode": file_episode,
                    "link": file_link,
                    "parsed": parsed,
                    "score": score,
                    "match_reason": match_reason,
                }

                scored_files.append(enriched_file)

            if is_episode_request and settings.SKIP_EXTRA_FILES:
                # an extra is never the episode file, unless nothing else matched
                episode_files = [
                    f for f in scored_files if not is_extra_file(f["title"])
                ]
                if episode_files:
                    scored_files = episode_files

            if not scored_files:
                if is_episode_request:
                    raise DebridLinkGenerationError(
                        self.store_name,
                        f"{self.store_name}: No file matched requested episode.",
                        upstream_error_code="EPISODE_MATCH_NOT_FOUND",
                        payload={
                            "hash": hash,
                            "season": season,
                            "episode": episode,
                            "target_air_date": target_air_date,
                        },
                    )
                logger.log(
                    "PLAYBACK",
                    f"No valid video files with links found in torrent {hash}",
                )
                return

            # Sort by score descending
            scored_files.sort(key=lambda x: x["score"], reverse=True)

            # Select best file
            target_file = scored_files[0]

            logger.log(
                "PLAYBACK",
                f"File selection for {hash}: selected '{target_file['title']}' "
                f"(score={target_file['score']:.1f}, reasons={target_file['match_reason']}) "
                f"from {len(scored_files)} candidates",
            )

            all_files_for_cache = []

            for f in scored_files:
                if f["season"] is not None or f["episode"] is not None:
                    all_files_for_cache.append(
                        {
                            "info_hash": hash,
                            "index": f["index"],
                            "title": f["title"],
                            "size": f["size"],
                            "season": f["season"]
                            if f["season"] is not None
                            else season,
                            "episode": f["episode"],
                            "parsed": f["parsed"],
                        }
                    )

            # Also ensure the selected file is cached with the REQUESTED season/episode
            # This handles cases where filename doesn't contain S/E info but user requested it
            if season is not None or episode is not None:
                all_files_for_cache.append(
                    {
                        "info_hash": hash,
                        "index": target_file["index"],
                        "title": target_file["title"],
                        "size": target_file["size"],
                        "season": season,
                        "episode": episode,
                        "parsed": target_file["parsed"],
                    }
                )

            if all_files_for_cache:
                schedule_cache_availability(self.store_name, all_files_for_cache)

            link = await self._post_store_json(
                f"/link/generate?client_ip={self.client_ip}",
                {"link": target_file["link"]},
                "generate download link",
            )

            link_url = link.get("data", {}).get("link")
            if not link_url:
                logger.warning(
                    f"Missing generated link for hash {hash} and target_file={target_file}. Full response payload: {link}"
                )
                raise DebridLinkGenerationError(
                    self.store_name,
                    f"{self.store_name}: Failed to generate download link.",
                    payload={
                        "hash": hash,
                        "target_file": target_file,
                        "response": link,
                    },
                )

            return link_url
        except DebridLinkGenerationError:
            raise
        except Exception as e:
            logger.exception(
                f"Exception while getting download link for {hash} ({type(e).__name__}): {e!r}"
            )
