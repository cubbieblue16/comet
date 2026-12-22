"""Later films served for an older movie ("A Cinderella Story" 2004 listed
"Cinderella 2015").

The movie year window has no upper bound, so a release passed on the loose
title cascade alone (one of the two significant words is 50% overlap). On the
live box 105 of the 227 stored rows of tt0356470 were other films: Cinderella
2015 / 2021 / 2006, Another Cinderella Story 2008, A Cinderella Story
Starstruck 2021. Release names below are taken from those rows.

Tests that set MOVIE_LATER_YEAR_GATE False pin the old behaviour; the rest
show the fix on new results (filter_worker) and on stored rows (read time).
"""

import asyncio

import orjson
import pytest
from RTN import parse

from comet.core.models import settings
from comet.services import identity
from comet.services.filtering import (filter_worker, has_reissue_marker,
                                      is_later_year_other_title,
                                      movie_title_keys, names_own_year)

TITLE = "A Cinderella Story"
YEAR = 2004
ACS = "tt0356470"

OWN = [
    "A.Cinderella.Story.2004.1080p.BluRay.x264-GRP",
    "A Cinderella Story (2004) [1080p] [WEBRip] [5.1] [YTS.MX]",
    "Cinderella Story 2004 720p BluRay x264",
    "Cinderella Story, A (2004) DVDRip",
    "A.Cinderella.Story.1080p.WEB-DL.mkv",
    # same title, later year: a re-release or a mislabel, cannot be told apart
    "A.Cinderella.Story.2008.720p.BluRay.x264-GRP",
]

OTHER_FILMS = [
    "Cinderella.2015.1080p.BluRay.x265-RBG.mp4",
    "Cinderella.2015.720p.BluRay.x264-SPARKS.mkv",
    "Cinderella (2015) (2160p BluRay x265 10bit HDR Tigole).mkv",
    "Cinderella.2021.1080p.WEBRip.x264.AAC5.1-[YTS.MX].mp4",
    "Cinderella [2006]x264DVDrip(KoreanHorror).mp4",
    "Another.Cinderella.Story.2008.1080p.BluRay.x264-GRP",
    "A.Cinderella.Story.Starstruck.2021.1080p.WEB-DL.DDP5.1.H.264-GRP",
]


def run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _no_catalog(monkeypatch):
    # stored movie rows also pass the remake gate: a catalog that knows nothing
    async def empty(title):
        return []

    identity.reset_state()
    monkeypatch.setattr(identity, "_fetch_cinemeta_movies", empty)
    yield
    identity.reset_state()


def _filter(names, title=TITLE, year=YEAR, media_type="movie", aliases=None):
    torrents = [{"title": n} for n in names]
    kept = filter_worker(torrents, title, year, None, media_type, aliases or {}, False)
    return [t["title"] for t in kept]


# ---- the rule ------------------------------------------------------------

def _other(name, title=TITLE, year=YEAR, media_type="movie", year_end=None, aliases=None):
    parsed = parse(name)
    return is_later_year_other_title(
        media_type,
        year,
        year_end,
        movie_title_keys(title, aliases or {}),
        name,
        parsed.parsed_title,
        parsed.year,
    )


@pytest.mark.parametrize("name", OTHER_FILMS)
def test_rule_flags_later_films(name):
    assert _other(name) is True


@pytest.mark.parametrize("name", OWN)
def test_rule_keeps_own_releases(name):
    assert _other(name) is False


def test_rule_keeps_release_that_names_the_movie_year():
    # collection: later year parsed, but the movie's own year is in the name
    name = "The Addams Family 1991 1993 1998 2019 2021 + Series threesixtyp"
    assert parse(name).year > 1994
    assert _other(name, title="Addams Family Values", year=1993) is False
    # same pack without the movie's year is another film's release
    assert _other("The Addams Family 2019 1080p BluRay x264-GRP", title="Addams Family Values", year=1993) is True


def test_rule_keeps_same_title_with_later_year():
    # festival year 2022, release year 2024: same film
    assert _other("Hundreds of Beavers 2024 1080p AMZN WEB-DL AAC2 0 H 264-FLUX mkv", title="Hundreds of Beavers", year=2022) is False


@pytest.mark.parametrize(
    "name,title,year",
    [
        ("Blade.Runner.The.Final.Cut.2007.1080p.BluRay.x264-GRP", "Blade Runner", 1982),
        ("Apocalypse.Now.Redux.2001.1080p.BluRay.x264-GRP", "Apocalypse Now", 1979),
        ("Avengers.Endgame.Encore.2026.IMAX.1080p.AAC5.1.10bit.H.265-AK", "Avengers: Endgame", 2019),
        ("Close.Encounters.of.the.Third.Kind.40th.Anniversary.2017.2160p.BluRay-GRP", "Close Encounters of the Third Kind", 1977),
        ("The.Abyss.Special.Edition.2024.2160p.WEB-DL-GRP", "The Abyss", 1989),
        ("Jurassic.Park.3D.2013.1080p.BluRay.x264-GRP", "Jurassic Park", 1993),
        ("The.Thing.4K.Remastered.2016.1080p.BluRay.x264-GRP", "The Thing", 1982),
        ("Jaws.Open.Matte.2012.1080p.BluRay.x264-GRP", "Jaws", 1975),
        ("Beauty.and.the.Beast.Signature.Collection.2016.1080p.BluRay-GRP", "Beauty and the Beast", 1991),
        ("Disneys.The.Lion.King.2011.1080p.BluRay.x264-GRP", "The Lion King", 1994),
        ("Le.Samourai.AKA.The.Godson.2011.1080p.BluRay.x264-GRP", "Le Samouraï", 1967),
        ("Class.of.1999.1080p.BluRay.x264-GRP", "Class of 1999", 1990),
    ],
)
def test_rule_keeps_re_release_editions(name, title, year):
    assert parse(name).year > year + 1
    assert _other(name, title=title, year=year) is False


@pytest.mark.parametrize(
    "name,title,year",
    [
        ("Transformers One 2024 MULTi VFF 1080p WEB EAC3 5 1 x264-FW mkv", "Transformers", 2007),
        ("Frozen II 2019 1080p BluRay x264-OFT.mkv", "Frozen", 2013),
        ("PAW Patrol The Mighty Movie 2023 FRENCH 1080p WEB H265-FW", "PAW Patrol: The Movie", 2021),
        ("The.Godfather.Part.III.1990.MULTI.BRRip.x264.mkv", "The Godfather", 1972),
    ],
)
def test_rule_flags_sequels(name, title, year):
    assert _other(name, title=title, year=year) is True


def test_rule_dual_title_needs_one_matching_part():
    assert _other("Brat / Brother (2015) BDRip 1080p", title="Brother", year=1997) is False
    # joined with a dash it stays one title: "Logan" is not "The Wolverine"
    assert _other("Logan - The Wolverine (2017) 2160p H265", title="The Wolverine", year=2013) is True


def test_rule_3d_is_read_as_an_edition():
    # "Jurassic Park 3D" (2013) is the 1993 film; the price is that a sequel
    # named "<title> 3D" is kept too
    assert _other("Step Up 3D (2010) UpScaled 2160p H265", title="Step Up", year=2006) is False


def test_rule_keeps_year_plus_one():
    assert _other("Cinderella.2005.1080p.BluRay.x264-GRP") is False


def test_rule_alias_counts_as_own_title():
    name = "Cinderella.2015.1080p.BluRay.x264-GRP"
    assert _other(name, aliases={"ez": ["Cinderella"]}) is False


def test_rule_series_and_ranges_untouched():
    name = "Cinderella.2015.1080p.BluRay.x264-GRP"
    assert _other(name, media_type="series") is False
    assert _other(name, year_end=2030) is False
    assert _other(name, year=None) is False


def test_rule_unknown_keeps():
    keys = movie_title_keys(TITLE, {})
    assert is_later_year_other_title("movie", YEAR, None, keys, "x", None, 2015) is False
    assert is_later_year_other_title("movie", YEAR, None, keys, "x", "Cinderella", None) is False
    assert is_later_year_other_title("movie", YEAR, None, frozenset(), "x", "Cinderella", 2015) is False
    assert is_later_year_other_title("movie", YEAR, None, keys, None, "Cinderella", 2015) is True


@pytest.mark.parametrize(
    "name,title,year",
    [
        ("X.Men.2016.2160p.UHD.BluRay.x265-GRP", "X-Men", 2000),
        ("Wall.E.2020.2160p.UHD.BluRay-GRP", "WALL·E", 2008),
        ("Face.Off.2023.2160p.UHD.BluRay-GRP", "Face/Off", 1997),
        ("Ben.Hur.2011.50th.Anniversary.1080p-GRP", "Ben-Hur", 1959),
        ("Ben.Hur.2011.1080p.BluRay-GRP", "Ben-Hur", 1959),
        # the other way round, and an article that is part of the name
        ("Spider-Man.2016.1080p.BluRay-GRP", "Spider Man", 2002),
        ("The.A.Team.2016.1080p.BluRay-GRP", "The A-Team", 2010),
        ("A.Team.2016.1080p.BluRay-GRP", "The A-Team", 2010),
    ],
)
def test_rule_keeps_a_title_spelled_joined_or_apart(monkeypatch, name, title, year):
    assert _other(name, title=title, year=year) is False
    # read time: stored rows do not pass the title cascade again
    monkeypatch.setattr(settings, "MOVIE_LATER_YEAR_GATE", True)
    assert _load(monkeypatch, _manager(title=title, year=year), [name]) == [name]


def test_rule_joined_spelling_with_edition_words():
    keys = movie_title_keys("X-Men", {})
    for parsed_title in ("X Men Special Edition", "X Men The Final Cut"):
        assert is_later_year_other_title("movie", 2000, None, keys, "x", parsed_title, 2016) is False
    assert is_later_year_other_title("movie", 2000, None, keys, "x", "X Men The Last Stand", 2006) is True


# a shared word is not enough: these are other films with a re-issue word
@pytest.mark.parametrize(
    "name,title,year",
    [
        ("Cinderella.2015.REMASTERED.1080p.BluRay.x264-GRP", "A Cinderella Story", 2004),
        ("The.Dark.Tower.2017.REMASTERED.1080p.BluRay.x264-GRP", "The Dark Knight", 2008),
        ("Little.Women.2019.REMASTERED.1080p.BluRay.x264-GRP", "The Little Mermaid", 1989),
        ("Avengers.Infinity.War.2026.Encore.1080p.WEB.H264-GRP", "Avengers: Endgame", 2019),
        ("Avengers.2026.Remastered.1080p.WEB.H264-GRP", "Avengers: Endgame", 2019),
        # known limit: a short title is not told apart from another film
        ("Leon.2015.Remastered.1080p.BluRay-GRP", "Léon: The Professional", 1994),
    ],
)
def test_rule_rejects_another_films_reissue(name, title, year):
    assert _other(name, title=title, year=year) is True


# names from the live store: a sequel's re-issue is still the sequel
@pytest.mark.parametrize(
    "name,title,year",
    [
        ("National Lampoons Christmas Vacation 1989 Remastered 1080p BluRay x264-RiPRG mkv", "National Lampoon's Vacation", 1983),
        ("Back.to.the.Future.Part.III.1990.REMASTERED.MULTi.1080p.BluRay.x264.DTS.AC3-DENDA.mkv", "Back to the Future", 1985),
        ("The.Matrix.Revolutions.2003.REMASTERED.BDRip.1080p.HDReactor.mkv", "The Matrix", 1999),
        ("Die Hard 2 Die Harder 1990 REMASTERED 1080p BluRay HEVC x265 5 1 BONE", "Die Hard", 1988),
        ("The.Godfather.Part.III.1990.The.Coppola.Restoration.1080p.BluRay.DTS-HD.MA.5.1.x264-LEGi0N.mkv", "The Godfather", 1972),
        ("The Santa Clause 2 2002 10th Anniversary Edition iNTERNAL BluRay 1080p MULTi REMUX AVC DTS-HD MA 5 1-Aish", "The Santa Clause", 1994),
    ],
)
def test_rule_rejects_a_sequels_reissue(name, title, year):
    assert _other(name, title=title, year=year) is True


def test_release_group_is_not_a_reissue_marker():
    assert has_reissue_marker("Cinderella.2015.1080p.BluRay.x264-DiAMOND") is False
    assert has_reissue_marker("Cinderella.2015.1080p.BluRay.x264-DiAMOND.mkv") is False
    assert has_reissue_marker("Cinderella.2015.Diamond.Edition.1080p.BluRay.x264-GRP") is True
    assert _other("Cinderella.2015.1080p.BluRay.x264-DiAMOND.mkv") is True


@pytest.mark.parametrize(
    "name",
    [
        "Beauty.and.the.Beast.2010.Diamond-Edition.1080p.BluRay-GRP",
        "Beauty.and.the.Beast.2010.Diamond_Edition.1080p.BluRay-GRP",
        "Ben-Hur.2011.50th-Anniversary.1080p-GRP",
    ],
)
def test_hyphen_joined_reissue_marker(name):
    assert has_reissue_marker(name) is True


def test_resolution_is_not_a_year():
    name = "The.Kid.2019.1920x1080.WEB-DL-GRP"
    assert names_own_year(name, 1921) is False
    assert names_own_year("The.Kid.2019.1920X1080.WEB-DL-GRP", 1921) is False
    assert names_own_year("The.Kid.1921.1920x1080.WEB-DL-GRP", 1921) is True
    assert names_own_year("Cinderella [2004]x264DVDrip.mp4", 2004) is True


# ---- new results: filter_worker -------------------------------------------

def test_filter_worker_old_behaviour_serves_other_films(monkeypatch):
    monkeypatch.setattr(settings, "MOVIE_LATER_YEAR_GATE", False)
    kept = _filter(OWN + OTHER_FILMS)
    assert kept == OWN + OTHER_FILMS


def test_filter_worker_drops_other_films(monkeypatch):
    monkeypatch.setattr(settings, "MOVIE_LATER_YEAR_GATE", True)
    kept = _filter(OWN + OTHER_FILMS)
    assert kept == OWN


def test_filter_worker_series_unchanged(monkeypatch):
    names = ["Cinderella.2015.S01E01.1080p.WEB.h264-GRP", "A.Cinderella.Story.S01E01.2015.1080p.WEB.h264-GRP"]
    monkeypatch.setattr(settings, "MOVIE_LATER_YEAR_GATE", False)
    before = _filter(names, media_type="series")
    monkeypatch.setattr(settings, "MOVIE_LATER_YEAR_GATE", True)
    assert _filter(names, media_type="series") == before


# ---- stored rows: read time -----------------------------------------------

def _manager(**kw):
    from comet.services.orchestration import TorrentManager

    args = dict(
        media_type="movie",
        media_full_id=ACS,
        media_only_id=ACS,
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


def _load(monkeypatch, tm, names):
    rows = [_row(f"h{i}", n) for i, n in enumerate(names)]

    async def fake_fetch(self, media_id):
        return rows

    monkeypatch.setattr(type(tm), "_fetch_cached_rows", fake_fetch)
    run(tm.get_cached_torrents())
    return [t["title"] for t in tm.torrents.values()]


def test_stored_rows_old_behaviour(monkeypatch):
    monkeypatch.setattr(settings, "MOVIE_LATER_YEAR_GATE", False)
    assert _load(monkeypatch, _manager(), OWN + OTHER_FILMS) == OWN + OTHER_FILMS


def test_stored_rows_of_other_films_hidden(monkeypatch):
    monkeypatch.setattr(settings, "MOVIE_LATER_YEAR_GATE", True)
    assert _load(monkeypatch, _manager(), OWN + OTHER_FILMS) == OWN


def test_stored_rows_series_unchanged(monkeypatch):
    monkeypatch.setattr(settings, "MOVIE_LATER_YEAR_GATE", True)
    monkeypatch.setattr(settings, "IDENTITY_GATE_ENABLED", False)
    tm = _manager(media_type="series", media_full_id=f"{ACS}:1:1", season=1, episode=1)
    names = ["Cinderella.2015.S01E01.1080p.WEB.h264-GRP"]
    rows = [dict(_row("h0", names[0]), episode=1)]

    async def fake_fetch(self, media_id):
        return rows

    monkeypatch.setattr(type(tm), "_fetch_cached_rows", fake_fetch)
    run(tm.get_cached_torrents())
    assert [t["title"] for t in tm.torrents.values()] == names
