"""Wrong-show identity gate, the same-title movie remake gate, and the
new-show year gate.

The title filter is deliberately loose (a release titled ``Ted Lasso`` passes
for the series ``Ted``).  This gate rejects a release only when its parsed
show name is POSITIVELY identified as a different series: a catalog lookup
returns a series whose scrubbed name EQUALS the scrubbed parsed title and
whose IMDb id differs from the requested one.  Anything that cannot be
identified (no exact hit, lookup failure, timeout, budget spent, gate off)
is kept exactly as before: the gate fails open everywhere.

The remake gate (movies) rejects a later-year release only when the catalog
lists another, well-known movie of the same name from exactly that year.  It
fails open the same way.

The new-show year gate only ever relaxes the "No Year for New Show" rule
(filtering.py), and only when the catalog confirms the requested series is the
one series of its name. Anything less leaves that rule in force.
"""

import asyncio
import re
import time
from collections import Counter, OrderedDict
from contextvars import ContextVar
from datetime import date as _date
from urllib.parse import quote

import aiohttp

from comet.core.logger import logger
from comet.core.models import settings
from comet.services.filtering import (_YEAR_TOKEN, _log_exclusion,
                                      has_reissue_marker, movie_title_keys,
                                      names_own_year, same_movie_title, scrub)
from comet.utils.http_client import http_client_manager

_CINEMETA_SEARCH_URL = "https://v3-cinemeta.strem.io/catalog/series/top/search={query}.json"
_CINEMETA_MOVIE_SEARCH_URL = "https://v3-cinemeta.strem.io/catalog/movie/top/search={query}.json"
_IMDB_ID = re.compile(r"tt\d+")
_ARTICLE = re.compile(r"^(?:the|a|an) ")
# first season/episode/year marker in a release name; the text before it is the
# title head as the uploader wrote it
_HEAD_END = re.compile(
    r"(?<![a-z0-9])(?:s\d{1,2} ?e\d{1,3}|s\d{1,2}|\d{1,2}x\d{1,3}|season \d+|(?:19|20)\d{2})(?![a-z0-9])"
)
_COUNTRY = {"us"}  # the catalog default; UK/AU/... editions are other series
# New-show year gate only: a catalog name with one of these after the title is
# still "the same name".
_NAME_QUALIFIER = re.compile(r" (?:us|usa|uk|au|ca|nz|\d{4})$")

MAX_LOOKUPS = 30  # old fixed cap; the live default is settings.IDENTITY_GATE_MAX_LOOKUPS
CONCURRENCY = 8
LOOKUP_TIMEOUT = 2.5
BUDGET = 4.0
MAX_TITLE_LEN = 120
# The remake gate makes one search per request; this is all it can add to one.
REMAKE_TIMEOUT = 3.0
# After a failed movie search, a request that has not started waiting skips the
# search for this long, so an outage does not slow every later request.
# Requests already waiting when the first failure lands still wait their own
# timeout.
REMAKE_FAILURE_BACKOFF = 60.0
# The movie search is ordered by popularity. A same-name film is a remake only
# in this many first results, or when it is listed above the requested film.
# Measured on the live store: 3 let "The Little Mermaid" (2024, 4th) and
# "Inside" (2024, 10th) through; an obscure namesake sits lower ("Titanic"
# 2012 is 14th, "Alien" 2024 is 15th).
REMAKE_MAX_RANK = 10
_remake_down_until = 0.0
# After a failed series search, the new-show year gate skips the search for this
# long (the year stays required), so an outage does not slow every request.
NEW_SHOW_FAILURE_BACKOFF = 60.0
_new_show_down_until = 0.0
# File names have their own meter: the worst case a request can wait on the
# file gate is FILE_BUDGET seconds (the torrent gate's 4 s is unchanged).
FILE_MAX_LOOKUPS = 20
FILE_BUDGET = 2.0
MAX_HEAD_WORDS = 8
_STOPWORDS = {"the", "a", "an", "of", "and", "in", "on", "to", "for"}

# Extras that are not the episode: kept tight so a real episode title is not hit.
_EXTRAS = re.compile(
    r"(?<![a-z0-9])(?:deleted[ ._-]*scenes?|featurettes?|behind[ ._-]*the[ ._-]*scenes?"
    r"|gag[ ._-]*reels?|bloopers?)(?![a-z0-9])",
    re.IGNORECASE,
)

# The gate of the request being served. Set by TorrentManager so the debrid
# layer (which has no reference to it) can gate file names. Tasks started
# afterwards (gather, background work) inherit it through context copying.
current_gate: "ContextVar[IdentityGate | None]" = ContextVar(
    "identity_gate", default=None
)

_POSITIVE_TTL = 30 * 86400
_NEGATIVE_TTL = 7 * 86400
_CACHE_MAX = 20000

# scrubbed title -> (expires_at, (exact-name hits ((imdb_id, name), ...), every
# imdb id the search returned)). The decision is made per requested id.
_cache: "OrderedDict[str, tuple[float, tuple]]" = OrderedDict()


def reset_state():
    """Clear the process-wide caches (tests)."""
    global _remake_down_until, _new_show_down_until
    _cache.clear()
    _remake_down_until = 0.0
    _new_show_down_until = 0.0


def _no_article(key: str) -> str:
    return _ARTICLE.sub("", key, count=1)


def _canon(key: str) -> str:
    """Article-insensitive, with a trailing "usa" read as "us"."""
    key = _no_article(key)
    return key[:-1] if key.endswith(" usa") else key


def _same_series_name(name: str, key: str) -> bool:
    """True when a catalog name is the scrubbed title `key`, allowing one
    trailing country code or year ("Scrubs (US)", "Scrubs (2001)")."""
    other, key = _canon(scrub(name)), _canon(key)
    return other == key or _NAME_QUALIFIER.sub("", other) == key


def _release_head(title) -> list[str]:
    """Scrubbed title head of a release name (before season/episode/year) as
    match candidates: the head itself and, when it ends in "us", the head
    without it. A localized prefix in another script is ignored. [] when the
    name has no season/episode/year marker."""
    if not isinstance(title, str):
        return []
    text = re.sub(r"[._]+", " ", title).lower()
    match = _HEAD_END.search(text)
    if not match:
        return []
    words = scrub(text[: match.start()]).split()
    while words and not words[0].isascii():
        words.pop(0)
    if not words:
        return []
    heads = [" ".join(words)]
    if len(words) > 1 and words[-1] in _COUNTRY:
        heads.append(" ".join(words[:-1]))
    return heads


def is_extra_file(name) -> bool:
    """True for a deleted scene / featurette / behind the scenes / gag reel /
    blooper file. Never the episode."""
    return isinstance(name, str) and _EXTRAS.search(name) is not None


def _words(text: str) -> set[str]:
    return {w for w in scrub(text or "").split() if w not in _STOPWORDS}


def _log_rejection(msg: str):
    _log_exclusion(msg)


def _cache_get(key: str):
    entry = _cache.get(key)
    if entry is None:
        return None
    if entry[0] <= time.time():
        _cache.pop(key, None)
        return None
    _cache.move_to_end(key)
    return entry[1]


def _cache_put(key: str, entry: tuple):
    ttl = _POSITIVE_TTL if entry[0] else _NEGATIVE_TTL
    _cache[key] = (time.time() + ttl, entry)
    _cache.move_to_end(key)
    while len(_cache) > _CACHE_MAX:
        _cache.popitem(last=False)


async def _search_cinemeta(
    url_template: str, title: str, timeout: float
) -> list[tuple[str, str, dict]]:
    """Cinemeta search -> [(imdb_id, name, meta)]. Raises on any failure."""
    url = url_template.format(query=quote(title, safe=""))
    session = await http_client_manager.get_session()
    async with session.get(
        url, timeout=aiohttp.ClientTimeout(total=timeout)
    ) as response:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}")
        payload = await response.json(content_type=None)

    if not isinstance(payload, dict) or not isinstance(payload.get("metas"), list):
        raise ValueError("unexpected Cinemeta payload")

    hits = []
    for meta in payload["metas"]:
        if not isinstance(meta, dict):
            continue
        imdb_id, name = meta.get("id"), meta.get("name")
        if (
            isinstance(imdb_id, str)
            and isinstance(name, str)
            and _IMDB_ID.fullmatch(imdb_id)
        ):
            hits.append((imdb_id, name, meta))
    return hits


async def _fetch_cinemeta(title: str) -> list[tuple[str, str]]:
    """Cinemeta series search -> [(imdb_id, name)]. Raises on any failure."""
    hits = await _search_cinemeta(_CINEMETA_SEARCH_URL, title, LOOKUP_TIMEOUT)
    return [(imdb_id, name) for imdb_id, name, _ in hits]


async def _fetch_cinemeta_movies(title: str) -> list[tuple[str, str, int | None]]:
    """Cinemeta movie search -> [(imdb_id, name, year)] in catalog order.  An
    entry without a release year stays (year None) so that the others keep
    their rank. Raises on any failure."""
    movies = []
    for imdb_id, name, meta in await _search_cinemeta(
        _CINEMETA_MOVIE_SEARCH_URL, title, REMAKE_TIMEOUT
    ):
        info = meta.get("releaseInfo")
        year = _YEAR_TOKEN.search(info) if isinstance(info, str) else None
        movies.append((imdb_id, name, int(year.group()) if year else None))
    return movies


class IdentityGate:
    """Per-request gate. One instance lives on a TorrentManager, so the lookup
    cap and the time budget are shared by every call made for that request."""

    def __init__(
        self,
        title: str,
        aliases,
        media_id,
        media_type: str,
        is_kitsu: bool = False,
        *,
        max_lookups: int | None = None,
        concurrency: int = CONCURRENCY,
        lookup_timeout: float = LOOKUP_TIMEOUT,
        budget: float = BUDGET,
        file_max_lookups: int = FILE_MAX_LOOKUPS,
        file_budget: float = FILE_BUDGET,
    ):
        self.title = title
        self.media_id = media_id
        self.media_type = media_type
        self.is_kitsu = is_kitsu
        if max_lookups is None:
            configured = getattr(settings, "IDENTITY_GATE_MAX_LOOKUPS", None)
            max_lookups = configured if isinstance(configured, int) and configured > 0 else MAX_LOOKUPS
        self.max_lookups = max_lookups
        self.concurrency = concurrency
        self.lookup_timeout = lookup_timeout
        self.budget = budget
        self.file_max_lookups = file_max_lookups
        self.file_budget = file_budget
        self.lookups = 0
        self.spent = 0.0
        self.file_lookups = 0
        self.file_spent = 0.0
        self.lookup_failures = 0
        self._failure_logged = False
        self.expected = {scrub(title or "")}
        if isinstance(aliases, dict):
            for names in aliases.values():
                if isinstance(names, (list, tuple, set)):
                    for name in names:
                        if isinstance(name, str):
                            self.expected.add(scrub(name))
        self.expected.discard("")
        self.expected_loose = {_canon(k) for k in self.expected}
        self.expected_words = set()
        for key in self.expected:
            self.expected_words |= _words(key)

    @property
    def enabled(self) -> bool:
        return bool(
            settings.IDENTITY_GATE_ENABLED
            and self.media_type == "series"
            and not self.is_kitsu
            and isinstance(self.media_id, str)
            and _IMDB_ID.fullmatch(self.media_id)
        )

    def _verdict(self, key: str, entry) -> tuple[str, str] | None:
        """(imdb_id, name) of the other series, or None (keep).

        Reject only on an exact-name hit with a different id AND the requested
        id absent from the whole result list: when the catalog returns the
        requested show for this title at all, it links the two."""
        exact, ids = entry
        if not exact or self.media_id in ids:
            return None
        if any(i == self.media_id for i, _ in exact):
            return None
        return exact[0]

    async def _lookup(self, key: str, raw_title: str):
        try:
            hits = await asyncio.wait_for(
                _fetch_cinemeta(raw_title), timeout=self.lookup_timeout
            )
        except Exception as exc:
            # failures are never cached and never reject
            self.lookup_failures += 1
            if not self._failure_logged:
                self._failure_logged = True
                logger.warning(
                    f"Identity gate: catalog lookup failed for {self.title} "
                    f"({self.media_id}), keeping torrents (fail open): {exc!r}"
                )
            return
        exact = tuple((i, n) for i, n in hits if scrub(n) == key)
        _cache_put(key, (exact, tuple(dict.fromkeys(i for i, _ in hits))))

    async def filter(self, items):
        items = list(items)
        if not items or not self.enabled:
            return items
        try:
            return await self._filter(items, files=False)
        except Exception as exc:
            logger.warning(f"Identity gate failed open: {exc!r}")
            return items

    async def filter_files(self, items):
        """Gate debrid file names ({"title": file name, "parsed": ParsedData}).

        Only the head of the file name (before season/episode/year) is looked
        up, and only when it shares a word with the requested show; a name
        with no title of its own ("S01E01.mkv") passes on its pack's verdict.
        Own meter: at most FILE_BUDGET seconds and FILE_MAX_LOOKUPS lookups."""
        items = list(items)
        if not items or not self.enabled or not settings.IDENTITY_GATE_FILES:
            return items
        try:
            return await self._filter(items, files=True)
        except Exception as exc:
            logger.warning(f"Identity gate (files) failed open: {exc!r}")
            return items

    def _head_challenge(self, head: str):
        words = head.split()
        if not words or len(words) > MAX_HEAD_WORDS:
            return None
        if not (set(words) - _STOPWORDS) & self.expected_words:
            return None
        return head, head

    def _item_key(self, item, files: bool):
        """(key, text to look up) for an item the gate must identify, or None
        when the item is kept without a lookup."""
        heads = _release_head(item.get("title"))
        head_other = bool(heads) and not any(
            _canon(head) in self.expected_loose for head in heads
        )
        if files:
            return self._head_challenge(heads[0]) if head_other else None
        parsed_title = getattr(item.get("parsed"), "parsed_title", None)
        if not isinstance(parsed_title, str):
            return None
        key = scrub(parsed_title)
        if not key:
            return None
        if key in self.expected or _canon(key) in self.expected_loose:
            # parsed title is the show but the release name leads with a
            # near-name ("Talking Bad S01E01" stored with parsed "Breaking Bad")
            if head_other and settings.IDENTITY_GATE_TITLE_HEAD:
                return self._head_challenge(heads[0])
            return None
        # the release name itself leads with the requested title and the
        # parser picked an episode title ("The Office (US) - S06E03 - The Promotion")
        if heads and not head_other:
            return None
        return key, parsed_title

    async def _filter(self, items, files: bool = False):
        keys: list[tuple[str, str] | None] = [self._item_key(i, files) for i in items]
        groups: dict[str, list] = {}
        raw: dict[str, str] = {}
        for item, entry in zip(items, keys):
            if entry is None:
                continue
            key, text = entry
            groups.setdefault(key, []).append(item)
            raw.setdefault(key, text)
        if not groups:
            return items

        verdicts: dict[str, tuple[str, str] | None] = {}
        pending: list[str] = []
        for key in groups:
            entry = _cache_get(key)
            if entry is not None:
                verdicts[key] = self._verdict(key, entry)
            elif len(raw[key]) <= MAX_TITLE_LEN:
                pending.append(key)

        if files:
            max_lookups, budget = self.file_max_lookups, self.file_budget
            used, spent = self.file_lookups, self.file_spent
        else:
            max_lookups, budget = self.max_lookups, self.budget
            used, spent = self.lookups, self.spent
        remaining_lookups = max_lookups - used
        remaining_time = budget - spent
        not_looked_up = 0
        unfinished = 0
        if pending:
            if remaining_lookups > 0 and remaining_time > 0:
                if settings.IDENTITY_GATE_RELEVANCE_FIRST:
                    # titles sharing a word with the requested show first, so
                    # a near-name release is not starved by unrelated titles
                    pending.sort(
                        key=lambda k: (
                            bool(_words(k) & self.expected_words),
                            len(groups[k]),
                        ),
                        reverse=True,
                    )
                else:
                    pending.sort(key=lambda k: len(groups[k]), reverse=True)
                chosen = pending[:remaining_lookups]
                not_looked_up = len(pending) - len(chosen)
                if files:
                    self.file_lookups += len(chosen)
                else:
                    self.lookups += len(chosen)
                sem = asyncio.Semaphore(self.concurrency)

                async def bounded(key):
                    async with sem:
                        await self._lookup(key, raw[key])

                started = time.monotonic()
                tasks = [asyncio.ensure_future(bounded(k)) for k in chosen]
                try:
                    await asyncio.wait(tasks, timeout=remaining_time)
                finally:
                    elapsed = time.monotonic() - started
                    if files:
                        self.file_spent += elapsed
                    else:
                        self.spent += elapsed
                for task in tasks:
                    if not task.done():
                        task.cancel()
                        unfinished += 1
                for key in chosen:
                    entry = _cache_get(key)
                    if entry is not None:
                        verdicts[key] = self._verdict(key, entry)
            else:
                not_looked_up = len(pending)
        if not_looked_up or unfinished:
            logger.warning(
                f"Identity gate: {not_looked_up} titles not looked up (lookup cap or "
                f"time budget spent) and {unfinished} lookups unfinished for "
                f"{self.title} ({self.media_id}){' [files]' if files else ''}; "
                f"keeping their {'files' if files else 'torrents'} (fail open)"
            )

        rejected = {k: v for k, v in verdicts.items() if v is not None}
        if not rejected:
            return items

        kept = []
        counts = Counter()
        for item, entry in zip(items, keys):
            key = entry[0] if entry else None
            verdict = rejected.get(key)
            if verdict is None:
                kept.append(item)
                continue
            counts[key] += 1
            parsed_title = getattr(item.get("parsed"), "parsed_title", None)
            _log_rejection(
                f"🪪 Rejected (Other Show) | {item.get('title')} | "
                f"Parsed: {parsed_title} | Is: {verdict[1]} ({verdict[0]}) | "
                f"Expected: {self.title} ({self.media_id})"
            )
        summary = ", ".join(
            f"{raw[k]} -> {rejected[k][1]} ({rejected[k][0]}) x{n}"
            for k, n in counts.most_common(5)
        )
        logger.log(
            "FILTER",
            f"🪪 Identity gate: rejected {sum(counts.values())} "
            f"{'files' if files else 'torrents'} of other "
            f"shows for {self.title} ({self.media_id}): {summary}",
        )
        return kept


class RemakeGate:
    """Per-request gate for same-title remakes ("The Little Mermaid 2023"
    offered for the 1989 film).

    The later-year gate (filtering.py) keeps a later year under the same title,
    because it can be the same film (festival year against release year). Only
    a catalog tells the two apart: a release is rejected when its year is later
    than the movie's year + 1, its name does not carry the movie's own year or
    a re-issue word, and another movie (different IMDb id) of the same name
    came out in exactly the release's year.  That movie must be well known
    (see REMAKE_MAX_RANK), and the year must not be one the catalog gives the
    requested movie. One catalog search per request at most, made only when a
    release gets that far."""

    def __init__(
        self,
        title: str,
        aliases,
        year: int,
        year_end: int,
        media_id,
        media_type: str,
        *,
        lookup_timeout: float = REMAKE_TIMEOUT,
    ):
        self.title = title
        self.aliases = aliases
        self.year = year
        self.year_end = year_end
        self.media_id = media_id
        self.media_type = media_type
        self.lookup_timeout = lookup_timeout
        # None until looked up; () after a failed lookup, so it is not retried
        # within this request
        self._movies = None
        self._lock = asyncio.Lock()

    @property
    def enabled(self) -> bool:
        return bool(
            settings.MOVIE_REMAKE_GATE
            and self.media_type == "movie"
            and self.title
            and self.year
            and not self.year_end
            and isinstance(self.media_id, str)
            and _IMDB_ID.fullmatch(self.media_id)
        )

    def _later_year(self, item) -> int | None:
        """The release's year when only the catalog can say whether it is this
        movie, else None (kept)."""
        year = getattr(item.get("parsed"), "year", None)
        if not year or year <= self.year + 1:
            return None
        if names_own_year(item.get("title"), self.year):
            return None
        # a marked re-issue ("2010 Diamond Edition") is the older film even
        # when another film of the same name came out that year
        if has_reissue_marker(item.get("title")):
            return None
        return year

    async def _search(self):
        global _remake_down_until
        async with self._lock:
            if self._movies is None:
                key = f"movie:{self.title.casefold()}"
                entry = _cache_get(key)
                if entry is None and time.time() < _remake_down_until:
                    # the catalog failed a moment ago: keep, do not wait again
                    self._movies = ()
                    return self._movies
                if entry is None:
                    try:
                        movies = tuple(
                            await asyncio.wait_for(
                                _fetch_cinemeta_movies(self.title),
                                timeout=self.lookup_timeout,
                            )
                        )
                    except Exception as exc:
                        # never cached across requests and never rejects
                        logger.warning(
                            f"Remake gate: catalog lookup failed for {self.title} "
                            f"({self.media_id}), keeping torrents (fail open): {exc!r}"
                        )
                        _remake_down_until = time.time() + REMAKE_FAILURE_BACKOFF
                        self._movies = ()
                        return self._movies
                    if not movies:
                        # may be a hiccup of the catalog: ask again next time
                        # (no back-off, the catalog did answer)
                        self._movies = ()
                        return self._movies
                    # a shared name is kept the long TTL, a unique one the short
                    name = movie_title_keys(self.title, {})
                    shared = sum(
                        y is not None and same_movie_title(n, name)
                        for _, n, y in movies
                    ) > 1
                    entry = (shared, movies)
                    _cache_put(key, entry)
                self._movies = entry[1]
            return self._movies

    async def filter(self, items):
        items = list(items)
        if not items or not self.enabled:
            return items
        try:
            return await self._filter(items)
        except Exception as exc:
            logger.warning(f"Remake gate failed open: {exc!r}")
            return items

    async def _filter(self, items):
        years = [self._later_year(item) for item in items]
        if not any(years):
            return items
        movies = await self._search()
        keys = movie_title_keys(self.title, self.aliases)
        # the requested movie's rank (0: not listed) and its year(s) there
        own_rank = next(
            (r for r, m in enumerate(movies, 1) if m[0] == self.media_id), 0
        )
        own_years = {y for i, _, y in movies if i == self.media_id}
        remakes = {}
        for rank, (imdb_id, name, year) in enumerate(movies, 1):
            if rank > REMAKE_MAX_RANK and rank > own_rank:
                continue
            if year is None or year in own_years or imdb_id == self.media_id:
                continue
            if same_movie_title(name, keys):
                # catalog order is popularity: log the first one of a year
                remakes.setdefault(year, imdb_id)

        kept = []
        counts = Counter()
        for item, year in zip(items, years):
            other = remakes.get(year)
            if other is None:
                kept.append(item)
                continue
            counts[(year, other)] += 1
            _log_rejection(
                f"🎬 Rejected (Remake) | {item.get('title')} | Year: {year} | "
                f"Is: {other} ({year}) | Expected: {self.title} ({self.media_id})"
            )
        if counts:
            summary = ", ".join(
                f"{year} -> {other} x{n}" for (year, other), n in counts.most_common(5)
            )
            logger.log(
                "FILTER",
                f"🎬 Remake gate: rejected {sum(counts.values())} torrents of other "
                f"movies for {self.title} ({self.media_id}): {summary}",
            )
        return kept


class NewShowYearGate:
    """Per-request answer to "must a release of this new show carry a year?".

    The rule exists to tell same-named series apart (Scrubs 2001 and 2026), so
    it is lifted only when a series search lists the requested id under this
    name and no other id under it. Everything else keeps the year required:
    gate off, failed lookup, not an IMDb id, and an empty or incomplete answer
    that does not list the requested show. A name followed by a country code or
    a year counts as the same name. One catalog search per request at most, and
    none for a while after a failed one."""

    def __init__(
        self,
        title: str,
        year: int,
        year_end: int,
        media_id,
        media_type: str,
        *,
        lookup_timeout: float = LOOKUP_TIMEOUT,
    ):
        self.title = title
        self.year = year
        self.year_end = year_end
        self.media_id = media_id
        self.media_type = media_type
        self.lookup_timeout = lookup_timeout
        self._required: bool | None = None
        self._lock = asyncio.Lock()

    def _is_candidate(self) -> bool:
        """True when the rule in filter_worker can fire and the catalog can
        answer for the requested id."""
        return bool(
            settings.NEW_SHOW_YEAR_GATE_LOOKUP
            and self.media_type == "series"
            and self.year
            and not self.year_end
            and self.year >= _date.today().year - 1
            and isinstance(self.media_id, str)
            and _IMDB_ID.fullmatch(self.media_id)
            and len(scrub(self.title or "").split()) == 1
        )

    async def required(self) -> bool:
        try:
            if not self._is_candidate():
                return True
            async with self._lock:
                if self._required is None:
                    self._required = await self._decide()
                return self._required
        except Exception as exc:
            logger.warning(f"New show year gate failed, year stays required: {exc!r}")
            return True

    async def _decide(self) -> bool:
        global _new_show_down_until
        key = scrub(self.title)
        # own namespace: scrubbed titles never contain ":"
        cache_key = f"newshow:{key}"
        entry = _cache_get(cache_key)
        if entry is None and time.time() < _new_show_down_until:
            return True
        if entry is None:
            try:
                hits = await asyncio.wait_for(
                    _fetch_cinemeta(self.title), timeout=self.lookup_timeout
                )
            except Exception as exc:
                # never cached across requests
                logger.warning(
                    f"New show year gate: catalog lookup failed for {self.title} "
                    f"({self.media_id}), year stays required: {exc!r}"
                )
                _new_show_down_until = time.time() + NEW_SHOW_FAILURE_BACKOFF
                return True
            ids = tuple(
                dict.fromkeys(
                    i for i, name in hits if _same_series_name(name, key)
                )
            )
            # a shared name is kept the long TTL, a unique one the short
            entry = (len(ids) > 1, ids)
            # an answer that neither lists the requested show nor shows a
            # shared name may be incomplete (catalog hiccup, show not indexed
            # yet): ask again next time
            if len(ids) > 1 or self.media_id in ids:
                _cache_put(cache_key, entry)
        required = entry[1] != (self.media_id,)
        if not required:
            logger.log(
                "FILTER",
                f"📅 New show year gate: no other series named {self.title}, "
                f"keeping releases without a year ({self.media_id})",
            )
        return required


async def clean_availability_files(files: list, episode_request: bool) -> list:
    """Debrid file infos ({"title", "parsed", ...}) for the request being
    served, minus extras (episode requests only) and files of another show.
    Fails open; used before files are served or written to the torrent cache."""
    if not files:
        return files
    if episode_request and settings.SKIP_EXTRA_FILES:
        files = [f for f in files if not is_extra_file(f.get("title"))]
    gate = current_gate.get()
    if gate is not None and files:
        files = await gate.filter_files(files)
    return files
