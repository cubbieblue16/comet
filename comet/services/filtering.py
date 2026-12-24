import re
from collections import OrderedDict, defaultdict
from datetime import date as _date
from threading import Event, Lock

from pydantic import ValidationError
from RTN import normalize_title, parse, title_match

from comet.core.logger import logger
from comet.core.models import settings
from comet.utils.languages import COUNTRY_TO_LANGUAGE
from comet.utils.parsing import ensure_multi_language

if settings.RTN_FILTER_DEBUG:

    def _log_exclusion(msg):
        logger.log("FILTER", msg)
else:

    def _log_exclusion(msg):
        pass


def quick_alias_match(
    text_normalized: str,
    ez_aliases_normalized: list[str],
    parsed_title_normalized: str = "",
):
    # Forward: alias is substring of torrent title
    # e.g. alias "wwe smackdown" in torrent "wwe smackdown 2026 03 20 1080p"
    if any(alias in text_normalized for alias in ez_aliases_normalized):
        return True
    # Reverse: parsed title is substring of an alias AND every other word in
    # the alias also appears in the torrent title.  The extra-word check
    # prevents false positives like parsed "daredevil" matching alias
    # "daredevil born again" — the torrent must contain "born" and "again"
    # to earn the match.  Still allows parsed "smackdown" to match alias
    # "wwe smackdown" when the torrent title contains "wwe".
    if parsed_title_normalized and len(parsed_title_normalized) >= 4:
        text_words = set(text_normalized.split())
        parsed_words = set(parsed_title_normalized.split())
        for alias in ez_aliases_normalized:
            if parsed_title_normalized in alias:
                alias_words = set(alias.split())
                extra_words = alias_words - parsed_words
                if all(word in text_words for word in extra_words):
                    return True
    return False


def _all_words_match(expected_normalized: str, text_normalized: str):
    """Check if all words from expected title appear in the torrent title."""
    return all(word in text_normalized for word in expected_normalized.split())


_STOP_WORDS = frozenset({
    "the", "a", "an", "and", "or", "of", "in", "on", "at", "to", "for",
    "is", "it", "by", "with", "from", "as", "be", "was", "are", "but",
    "not", "no", "do", "if", "so", "up", "out", "all", "its", "vs",
})


def _significant_word_overlap(expected_normalized: str, text_normalized: str) -> bool:
    """Accept if >= 50% of significant words from expected title appear in
    the torrent title.  Significant = 3+ chars and not a stop word."""
    expected_words = expected_normalized.split()
    significant = [w for w in expected_words if len(w) >= 3 and w not in _STOP_WORDS]
    if not significant:
        return False
    text_words = set(text_normalized.split())
    matches = sum(1 for w in significant if w in text_words)
    return matches / len(significant) >= 0.5


def _digit_tokens(normalized: str) -> list[str]:
    return [t for t in normalized.split() if t.isdigit()]


def _digit_tokens_match(expected_normalized: str, text_normalized: str) -> bool:
    """When the expected title contains numeric tokens (e.g. '42' in
    'WrestleMania 42', '300' in 'UFC 300', '9' in 'Fast 9'), those digits must
    appear as whole-word tokens in the torrent title. Numbers are usually the
    key differentiator between sibling events/sequels — without this, loose
    matchers happily accept WrestleMania 40/41 for a WrestleMania 42 query.
    """
    expected_digits = _digit_tokens(expected_normalized)
    if not expected_digits:
        return True
    text_words = set(text_normalized.split())
    return all(d in text_words for d in expected_digits)


def scrub(t: str):
    return " ".join(normalize_title(t).split())


_ARTICLES = frozenset({"the", "a", "an"})
# not the width of a resolution ("1920x1080")
_YEAR_TOKEN = re.compile(r"(?<!\d)(?:19|20)\d{2}(?!\d|[xX]\d)")


# Words a re-release adds to the title of the same film ("Blade Runner The
# Final Cut" 2007, "Apocalypse Now Redux" 2001, "Avengers Endgame Encore").
_EDITION_WORDS = frozenset({
    "cut", "final", "redux", "restored", "restoration", "remastered",
    "remaster", "encore", "special", "edition", "anniversary", "version",
    "roadshow", "extended", "unrated", "uncut", "theatrical", "director",
    "directors", "despecialized", "imax", "ultimate", "collectors",
    "criterion", "rerelease", "3d", "4k", "uhd", "hybrid", "open", "matte",
    "signature", "collection", "diamond", "platinum", "skynet", "disney",
    "disneys",
})
_TITLE_PARTS = re.compile(r"\s+aka\s+|\s*[/|]\s*", re.IGNORECASE)
_ORDINAL = re.compile(r"\d+(?:st|nd|rd|th)")


def _is_edition_word(word: str) -> bool:
    return word in _EDITION_WORDS or _ORDINAL.fullmatch(word) is not None


def _title_key(text: str) -> tuple:
    """Words of a title without articles, order-free, so "Cinderella Story, A"
    and "A Cinderella Story" give the same key."""
    return tuple(sorted(w for w in scrub(text).split() if w not in _ARTICLES))


def _joined_forms(words: list) -> set:
    """A title's words as one word, so "X Men" (dotted release name) equals
    "X-Men".  Also without the leading article and without any: "a" is a word
    of its own in "A Team" and part of the name in "The A-Team"."""
    forms = {"".join(words), "".join(w for w in words if w not in _ARTICLES)}
    if words and words[0] in _ARTICLES:
        forms.add("".join(words[1:]))
    forms.discard("")
    return forms


def movie_title_keys(title: str, aliases: dict) -> frozenset:
    """Keys of every name the requested movie goes by (title and aliases): the
    words of each, and each joined form as a one-word key."""
    names = [title] if title else []
    for titles in (aliases or {}).values():
        names.extend(alias for alias in titles if alias)
    keys = set()
    for name in names:
        keys.add(_title_key(name))
        keys.update((form,) for form in _joined_forms(scrub(name).split()))
    keys.discard(())
    return frozenset(keys)


def same_movie_title(text: str, title_keys: frozenset) -> bool:
    """True when text is one of the movie's names (see movie_title_keys)."""
    return _title_key(text) in title_keys or any(
        (form,) in title_keys for form in _joined_forms(scrub(text).split())
    )


# Words in a release name that mark a re-issue of an older film, never a new
# one ("Beauty.and.the.Beast.2010.Diamond.Edition" is the 1991 film).
_REISSUE_WORDS = frozenset({
    "diamond", "platinum", "signature", "anniversary", "restored",
    "restoration", "remastered", "remaster", "criterion", "collectors",
    "redux", "despecialized", "rerelease", "encore", "roadshow",
})


# The release group at the end of a name ("...x264-DiAMOND", "...-GRP.mkv").
_RELEASE_GROUP = re.compile(r"-[A-Za-z0-9]+(?:\.[A-Za-z0-9]{2,4})?\s*$")


def has_reissue_marker(torrent_title: str) -> bool:
    """True when a release name says it is a re-issue of an older film."""
    # a release group can be spelled like a marker ("-DiAMOND"): not a marker
    text = _RELEASE_GROUP.sub("", torrent_title or "")
    # scrub() would join "Diamond-Edition" into one word
    text = re.sub(r"[-_]", " ", text)
    return not _REISSUE_WORDS.isdisjoint(scrub(text).split())


def names_own_year(torrent_title: str, year: int) -> bool:
    """True when a release name carries the movie's year, or one next to it."""
    own_years = {str(year - 1), str(year), str(year + 1)}
    return bool(own_years.intersection(_YEAR_TOKEN.findall(torrent_title or "")))


def is_later_year_other_title(
    media_type: str,
    year: int,
    year_end: int,
    title_keys: frozenset,
    torrent_title: str,
    parsed_title: str,
    parsed_year: int,
) -> bool:
    """True when a release offered for a movie is a different, later film.

    The year window for movies has no upper bound (re-releases, festival
    year versus release year, yearly events), so a sequel or an unrelated
    film that shares a title word passed on a loose title match alone:
    "Cinderella 2015" and "Another Cinderella Story 2008" were served for
    "A Cinderella Story" (2004).  A release is rejected only when all hold:
    its year is later than the movie's year + 1, its parsed title is not one
    of the movie's own names (edition words such as "Final Cut" aside), and
    its name does not carry the movie's own year (a collection
    such as "... 1991 1993 2019" still holds the movie).
    Anything unknown keeps the release.
    """
    if media_type != "movie" or not year or year_end:
        return False
    if not parsed_year or not parsed_title or not title_keys:
        return False
    if parsed_year <= year + 1:
        return False
    # a dual-title name ("Brat / Brother", "Le Samourai AKA The Godson") is
    # the movie when any one of its parts is
    for part in [parsed_title, *_TITLE_PARTS.split(parsed_title)]:
        parsed_key = _title_key(part)
        if not parsed_key:
            continue
        if same_movie_title(part, title_keys):
            return False
        parsed_words = set(parsed_key)
        # the same with edition words around ("X Men Final Cut" for "X-Men")
        core = [w for w in scrub(part).split() if not _is_edition_word(w)]
        if any((form,) in title_keys for form in _joined_forms(core)):
            return False
        for key in title_keys:
            own_words = set(key)
            if own_words <= parsed_words and all(
                _is_edition_word(word) for word in parsed_words - own_words
            ):
                return False
            # a year that is part of the title ("Class of 1999", 1990) is
            # read as the release year
            if str(parsed_year) in own_words:
                return False
    # A re-issue word in the name does not keep it: under another title it is
    # another film's re-issue ("Die Hard 2 1990 Remastered" for "Die Hard",
    # "Cinderella 2015 Remastered" for "A Cinderella Story").
    return not names_own_year(torrent_title, year)


class _ParseCacheShard:
    __slots__ = ("lock", "data", "inflight")

    def __init__(self):
        self.lock = Lock()
        self.data = OrderedDict()
        self.inflight = {}


_PARSE_CACHE_SIZE = settings.FILTER_PARSE_CACHE_SIZE
_PARSE_CACHE_SHARDS = max(settings.FILTER_PARSE_CACHE_SHARDS, 1)
_PARSE_CACHE_DEDUP_INFLIGHT = settings.FILTER_PARSE_CACHE_DEDUP_INFLIGHT
_PARSE_CACHE_DEDUP_TIMEOUT = 5.0

if _PARSE_CACHE_SIZE > 0:
    _PARSE_CACHE_EFFECTIVE_SHARDS = min(_PARSE_CACHE_SHARDS, _PARSE_CACHE_SIZE)
else:
    _PARSE_CACHE_EFFECTIVE_SHARDS = 0

if _PARSE_CACHE_EFFECTIVE_SHARDS > 0:
    _PARSE_CACHE_SHARD_SIZES = [
        (_PARSE_CACHE_SIZE // _PARSE_CACHE_EFFECTIVE_SHARDS)
        + (1 if i < (_PARSE_CACHE_SIZE % _PARSE_CACHE_EFFECTIVE_SHARDS) else 0)
        for i in range(_PARSE_CACHE_EFFECTIVE_SHARDS)
    ]
else:
    _PARSE_CACHE_SHARD_SIZES = []

_parse_cache = [_ParseCacheShard() for _ in range(_PARSE_CACHE_EFFECTIVE_SHARDS)]


def _parse_cache_shard_for(title: str):
    shard_idx = hash(title) % _PARSE_CACHE_EFFECTIVE_SHARDS
    return shard_idx, _parse_cache[shard_idx], _PARSE_CACHE_SHARD_SIZES[shard_idx]


def _clone_parsed(parsed):
    if hasattr(parsed, "model_copy"):
        return parsed.model_copy(deep=True)
    return parsed.copy(deep=True)


def _parse_with_cache(title: str):
    if _PARSE_CACHE_SIZE <= 0 or _PARSE_CACHE_EFFECTIVE_SHARDS <= 0:
        return parse(title)

    _, shard, max_size = _parse_cache_shard_for(title)
    if max_size <= 0:
        return parse(title)

    if _PARSE_CACHE_DEDUP_INFLIGHT:
        return _parse_with_cache_dedup(title, shard, max_size)
    else:
        return _parse_with_cache_simple(title, shard, max_size)


def _parse_with_cache_simple(title: str, shard: _ParseCacheShard, max_size: int):
    with shard.lock:
        cached = shard.data.get(title)
        if cached is not None:
            shard.data.move_to_end(title)
            return _clone_parsed(cached)

    parsed = parse(title)
    cached = _clone_parsed(parsed)

    with shard.lock:
        shard.data[title] = cached
        if len(shard.data) > max_size:
            shard.data.popitem(last=False)

    return parsed


def _parse_with_cache_dedup(title: str, shard: _ParseCacheShard, max_size: int):
    inflight_event = None
    do_parse = False

    with shard.lock:
        cached = shard.data.get(title)
        if cached is not None:
            shard.data.move_to_end(title)
            return _clone_parsed(cached)

        inflight_event = shard.inflight.get(title)
        if inflight_event is None:
            inflight_event = Event()
            shard.inflight[title] = inflight_event
            do_parse = True

    if not do_parse:
        if not inflight_event.wait(timeout=_PARSE_CACHE_DEDUP_TIMEOUT):
            return parse(title)

        with shard.lock:
            cached = shard.data.get(title)
            if cached is not None:
                shard.data.move_to_end(title)
                return _clone_parsed(cached)

        return parse(title)

    return _do_parse_and_cache(title, shard, max_size, inflight_event)


def _do_parse_and_cache(
    title: str,
    shard: _ParseCacheShard,
    max_size: int,
    inflight_event: Event,
):
    try:
        parsed = parse(title)
        cached = _clone_parsed(parsed)
        with shard.lock:
            shard.data[title] = cached
            if len(shard.data) > max_size:
                shard.data.popitem(last=False)
            shard.inflight.pop(title, None)
        return parsed
    except BaseException:
        with shard.lock:
            shard.inflight.pop(title, None)
        raise
    finally:
        inflight_event.set()


def exact_title_keys(title: str, aliases) -> set:
    """Scrubbed requested title and aliases, for has_exact_title."""
    keys = {scrub(title)}
    for titles in aliases.values():
        keys.update(scrub(t) for t in titles)
    keys.discard("")
    return keys


def has_exact_title(parsed_title, keys) -> bool:
    """True when the release's parsed title IS one of the keys, not merely
    contains it ("Finding Timberlake" is not "Timberlake")."""
    return bool(parsed_title) and scrub(parsed_title) in keys


def filter_worker(
    torrents,
    title,
    year,
    year_end,
    media_type,
    aliases,
    remove_adult_content,
    require_new_show_year=True,
):
    results = []

    tz_aliases = set()
    country_aliases = {}
    alias_to_langs = defaultdict(set)

    if settings.SMART_LANGUAGE_DETECTION:
        main_title_scrubbed = scrub(title)

        for country, titles in aliases.items():
            if country == "ez":
                for t in titles:
                    scrubbed_t = scrub(t)
                    tz_aliases.add(scrubbed_t)
                    alias_to_langs[scrubbed_t].add("neutral")
                continue

            lang = COUNTRY_TO_LANGUAGE.get(country)
            for t in titles:
                scrubbed_t = scrub(t)
                tz_aliases.add(scrubbed_t)
                if lang:
                    alias_to_langs[scrubbed_t].add(lang)
                else:
                    alias_to_langs[scrubbed_t].add("neutral")

        # Only trust aliases that map to exactly one non-english language
        # and are not the main title itself.
        for scrubbed_t, langs in alias_to_langs.items():
            if scrubbed_t == main_title_scrubbed:
                continue

            if len(langs) == 1:
                lang = list(langs)[0]
                if lang not in ("neutral", "en"):
                    country_aliases[scrubbed_t] = lang
    else:
        for country, titles in aliases.items():
            for t in titles:
                tz_aliases.add(scrub(t))

    # Always include the canonical title so it participates in matching
    title_scrubbed = scrub(title)
    tz_aliases.add(title_scrubbed)

    ez_aliases_normalized = list(tz_aliases)
    later_year_title_keys = (
        movie_title_keys(title, aliases)
        if settings.MOVIE_LATER_YEAR_GATE and media_type == "movie"
        else frozenset()
    )
    min_year = 0
    max_year = _date.today().year + 1

    if year:
        if year_end:
            min_year = year
            max_year = year_end
        else:
            min_year = year - 1

    for torrent in torrents:
        torrent_title = torrent["title"]
        torrent_title_lower = torrent_title.lower()

        if "sample" in torrent_title_lower or torrent_title == "":
            _log_exclusion(f"🚫 Rejected (Sample/Empty) | {torrent_title}")
            continue

        # temp fix while waiting for RTN to fix their parsing
        try:
            parsed = _parse_with_cache(torrent_title)
        except ValidationError:
            cleaned = torrent_title.replace("[", "").replace("]", "").replace("(", "").replace(")", "").strip()
            if cleaned and cleaned != torrent_title:
                try:
                    parsed = _parse_with_cache(cleaned)
                    _log_exclusion(f"⚠️ Parse retry succeeded (cleaned) | {torrent_title}")
                except (ValidationError, Exception):
                    _log_exclusion(f"❌ Rejected (Parse Error after retry) | {torrent_title}")
                    continue
            else:
                _log_exclusion(f"❌ Rejected (Parse Error) | {torrent_title}")
                continue

        if parsed.parsed_title and country_aliases:
            language = country_aliases.get(scrub(parsed.parsed_title))
            if language and language not in parsed.languages:
                _log_exclusion(
                    f"🏷️ Added Language (Alias) | {torrent_title} | {language}"
                )
                parsed.languages.append(language)

        ensure_multi_language(parsed)

        if remove_adult_content and parsed.adult:
            _log_exclusion(f"🔞 Rejected (Adult) | {torrent_title}")
            continue

        if not parsed.parsed_title:
            _log_exclusion(f"⚠️ No parsed title, using raw | {torrent_title}")

        scrubbed_torrent = scrub(torrent_title)
        parsed_title_scrubbed = scrub(parsed.parsed_title) if parsed.parsed_title else scrub(torrent_title)
        alias_matched = ez_aliases_normalized and quick_alias_match(
            scrubbed_torrent, ez_aliases_normalized, parsed_title_scrubbed
        )
        if not alias_matched:
            # Fallback cascade — accept on first match:
            # 1. All words present
            # 2. >= 50% significant word overlap
            # 3. Levenshtein 85% similarity
            if not _all_words_match(title_scrubbed, scrubbed_torrent):
                if not _significant_word_overlap(title_scrubbed, scrubbed_torrent):
                    if not title_match(title, parsed.parsed_title or torrent_title, aliases=aliases):
                        _log_exclusion(
                            f"❌ Rejected (Title Mismatch) | {torrent_title} | Parsed: {parsed.parsed_title} | Expected: {title}"
                        )
                        continue

        if year and parsed.year:
            if not (min_year <= parsed.year <= max_year):
                if year_end:
                    expected = f"{year}-{year_end}"
                else:
                    expected = f">={min_year}"

                _log_exclusion(
                    f"📅 Rejected (Year Mismatch) | {torrent_title} | Year: {parsed.year} | Expected: {expected}"
                )
                continue

        if later_year_title_keys and is_later_year_other_title(
            media_type,
            year,
            year_end,
            later_year_title_keys,
            torrent_title,
            parsed.parsed_title,
            parsed.year,
        ):
            _log_exclusion(
                f"📅 Rejected (Later Year, Other Title) | {torrent_title} | Parsed: {parsed.parsed_title} | Year: {parsed.year} | Expected: {title} ({year})"
            )
            continue

        # Reboot/revival protection: for a brand-new SINGLE-WORD-titled
        # series, require the year in the torrent filename.  Without it
        # there is no way to distinguish old same-named shows (e.g. Scrubs
        # 2001 vs 2026).  Multi-word titles are already disambiguated by
        # the alias match requiring the full title to appear in the
        # torrent, so this gate is skipped for them (otherwise real
        # torrents like "Daredevil.Born.Again.S02E04" get rejected).
        # require_new_show_year is the request's answer from NewShowYearGate
        # (identity.py): False only when the catalog lists the requested show as
        # the one series of this name. A yearless release must then be titled
        # exactly the show (or an alias): the loose matching above also passes
        # other shows that only contain the word.
        if (
            year
            and not parsed.year
            and not year_end
            and media_type == "series"
            and year >= _date.today().year - 1
            and len(title_scrubbed.split()) <= 1
        ):
            if require_new_show_year:
                _log_exclusion(
                    f"📅 Rejected (No Year for New Show) | {torrent_title} | Show Year: {year}"
                )
                continue
            if not has_exact_title(parsed.parsed_title, tz_aliases):
                _log_exclusion(
                    f"📅 Rejected (No Year, Other Title) | {torrent_title} | Parsed: {parsed.parsed_title} | Expected: {title}"
                )
                continue

        # Hard gate: if the expected title has numeric tokens, require them
        # in the torrent title. Runs after the match cascade so it also rejects
        # near-matches that the Levenshtein/overlap path would otherwise pass.
        if not _digit_tokens_match(title_scrubbed, scrubbed_torrent):
            _log_exclusion(
                f"🔢 Rejected (Number Mismatch) | {torrent_title} | Parsed: {parsed.parsed_title} | Expected: {title} (requires {_digit_tokens(title_scrubbed)})"
            )
            continue

        torrent["parsed"] = parsed
        results.append(torrent)
    return results
