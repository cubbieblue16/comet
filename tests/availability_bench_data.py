"""Synthetic StremThru availability payload with pack-heavy file lists.

Deterministic (seeded) so the benchmark and the equivalence test see the same
data. No network. Breaking Bad seasons 1-5 plus a small daily-show slice for
the date-naming request shape.
"""

import random

SEASON_EPISODES = {1: 7, 2: 13, 3: 13, 4: 13, 5: 16}
TITLES = {
    (1, 1): "Pilot", (1, 2): "Cat's in the Bag", (1, 3): "And the Bag's in the River",
    (1, 4): "Cancer Man", (1, 5): "Gray Matter", (1, 6): "Crazy Handful of Nothin",
    (1, 7): "A No-Rough-Stuff-Type Deal",
}
GROUPS = ["DEMAND", "CtrlHD", "NTb", "RARBG", "YIFY", "ION10", "NTG", "SiGMA", "TEPES", "FGT"]
QUALITIES = [
    "720p.BluRay.x264", "1080p.BluRay.x264", "1080p.BluRay.DD5.1.x264",
    "2160p.UHD.BluRay.x265.10bit.HDR.DTS-HD.MA.5.1", "480p.DVDRip.XviD",
    "1080p.WEB-DL.DDP5.1.H.264", "720p.HDTV.x264",
]
EXTRAS = [
    "Featurette - Behind the Scenes.mkv", "Deleted Scenes.mkv", "Gag Reel.mp4",
    "Inside Breaking Bad.mkv", "Commentary - Vince Gilligan.mkv", "Trailer.mkv",
    "Sample/sample.mkv", "Breaking.Bad.S01E01.sample.mkv",
]
NON_VIDEO = ["info.nfo", "poster.jpg", "Subs/English.srt", "Subs/Spanish.srt", "readme.txt", "cover.png"]


def _ep_name(rng, style, s, e, q, grp):
    title = TITLES.get((s, e), f"Episode {e}").replace("'", "").replace(" ", ".")
    spaced = title.replace(".", " ")
    if style == 0:
        return f"Breaking.Bad.S{s:02d}E{e:02d}.{q}-{grp}.mkv"
    if style == 1:
        return f"Breaking Bad - {s}x{e:02d} - {spaced}.mkv"
    if style == 2:
        return f"Breaking Bad S{s:02d}E{e:02d} {spaced} {q.replace('.', ' ')}-{grp}.mkv"
    if style == 3:
        return f"S{s:02d}E{e:02d}.{title}.mkv"
    if style == 4:
        return f"{e:02d} - {spaced}.mkv"  # season only in folder
    if style == 5:
        return f"Breaking.Bad.S{s:02d}.E{e:02d}.{q}-{grp}.mp4"
    if style == 6 and e < SEASON_EPISODES[s]:
        return f"Breaking.Bad.S{s:02d}E{e:02d}-E{e + 1:02d}.{q}-{grp}.mkv"
    return f"breaking_bad_s{s:02d}e{e:02d}_{q.replace('.', '_').lower()}.avi"


def build_payload(seed=7, n_torrents=250, date_torrents=6):
    rng = random.Random(seed)
    items = []
    n_pack = int(n_torrents * 0.33)
    n_complete = int(n_torrents * 0.42)
    n_single = n_torrents - n_pack - n_complete - date_torrents
    n = 0

    def add(files):
        nonlocal n
        n += 1
        h = f"{n:040x}"
        out = [{"index": i, "name": f, "size": rng.randint(50, 9000) * 1_000_000}
               for i, f in enumerate(files)]
        items.append({"hash": h, "status": "cached", "files": out})

    def season_files(root, s, style, q, grp, folder_style):
        files = []
        for e in range(1, SEASON_EPISODES[s] + 1):
            name = _ep_name(rng, style, s, e, q, grp)
            folder = {0: f"{root}.S{s:02d}.{q}-{grp}", 1: f"Season {s}", 2: ""}[folder_style]
            files.append(f"{folder}/{name}" if folder else name)
            if rng.random() < 0.3:
                files.append(f"{root}.S{s:02d}.{q}-{grp}/Subs/{name.rsplit('.', 1)[0]}.srt")
        return files

    for _ in range(n_pack):  # single-season packs
        s = rng.randint(1, 5)
        style = rng.choice([0, 0, 0, 1, 2, 3, 4, 5, 6, 7])
        q, grp = rng.choice(QUALITIES), rng.choice(GROUPS)
        files = season_files("Breaking.Bad", s, style, q, grp, rng.choice([0, 1, 2]))
        files += rng.sample(EXTRAS, rng.randint(0, 4)) + rng.sample(NON_VIDEO, rng.randint(1, 4))
        add(files)
    for _ in range(n_complete):  # complete-series packs
        style = rng.choice([0, 1, 2, 5])
        q, grp = rng.choice(QUALITIES), rng.choice(GROUPS)
        files = []
        for s in SEASON_EPISODES:
            files += season_files("Breaking.Bad.COMPLETE", s, style, q, grp, 1)
        files += rng.sample(EXTRAS, 5) + rng.sample(NON_VIDEO, 3)
        add(files)
    for _ in range(n_single):  # single-episode torrents
        s = rng.randint(1, 5)
        e = rng.randint(1, SEASON_EPISODES[s])
        q, grp = rng.choice(QUALITIES), rng.choice(GROUPS)
        add([_ep_name(rng, rng.choice([0, 1, 2, 3, 5]), s, e, q, grp), "info.nfo"])
    for i in range(date_torrents):  # daily-show date naming
        base = 14 + i
        add([f"The.Daily.Show.2024.03.{d:02d}.1080p.WEB.h264-{rng.choice(GROUPS)}.mkv"
             for d in range(max(1, base - 3), base + 3)] + ["info.nfo"])
    # a movie-ish torrent and one uncached item the client must ignore
    add(["Inception.2010.1080p.BluRay.x264-SPARKS.mkv", "Inception.2010.sample.mkv"])
    items.append({"hash": "f" * 40, "status": "queued", "files": []})
    return {"data": {"items": items}}


# Request shapes: (name, video_id, media_only_id, target_air_date)
REQUESTS = [
    ("series-episode", "tt0903747:1:1", "tt0903747", "2008-01-20"),
    ("series-later-season", "tt0903747:5:6", "tt0903747", "2012-08-26"),
    ("movie", "tt1375666", "tt1375666", None),
    ("date-naming", "tt0115147:2024:75", "tt0115147", "2024-03-15"),
    ("series-no-episode-match", "tt0903747:9:9", "tt0903747", "2013-01-01"),
]
