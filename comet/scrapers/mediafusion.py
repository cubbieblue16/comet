from comet.core.logger import log_scraper_error, logger
from comet.scrapers.base import BaseScraper
from comet.scrapers.helpers.mediafusion import mediafusion_config
from comet.scrapers.models import ScrapeRequest


class MediaFusionScraper(BaseScraper):
    def __init__(
        self,
        manager,
        session,
        url: str,
        password: str | None = None,
    ):
        super().__init__(manager, session, url)
        self.password = password

    async def scrape(self, request: ScrapeRequest):
        torrents = []
        try:
            headers = mediafusion_config.get_headers_for_password(self.password)

            async with self.session.get(
                f"{self.url}/stream/{request.media_type}/{request.media_id}.json",
                headers=headers,
            ) as response:
                results = await response.json()

            skipped = 0
            for torrent in results["streams"]:
                try:
                    title_full = torrent["description"]
                    lines = title_full.split("\n")

                    title = lines[0].replace("📂 ", "").replace("/", "")

                    seeders = None
                    if len(lines) > 1 and "👤" in lines[1]:
                        try:
                            seeders = int(lines[1].split("👤 ")[1].split("\n")[0])
                        except (ValueError, IndexError):
                            pass

                    tracker_parts = lines[-1].split("🔗 ")
                    tracker = (
                        tracker_parts[1] if len(tracker_parts) > 1 else "MediaFusion"
                    )

                    torrents.append(
                        {
                            "title": title,
                            "infoHash": torrent["infoHash"].lower(),
                            "fileIndex": torrent.get("fileIdx", None),
                            "seeders": seeders,
                            # None when MediaFusion omits videoSize (size unknown).
                            # Not the pack size but still useful for prowlarr users
                            "size": torrent["behaviorHints"].get("videoSize"),
                            "tracker": f"MediaFusion|{tracker}",
                            "sources": torrent.get("sources", []),
                        }
                    )
                except Exception:
                    skipped += 1

            if skipped:
                logger.debug(
                    f"MediaFusion: skipped {skipped} malformed stream item(s) for {request.media_id}"
                )
        except Exception as e:
            log_scraper_error("MediaFusion", self.url, request.media_id, e)

        return torrents
