"""SCRAPER_TIMEOUT_OVERRIDES: per-scraper cap, unchanged behaviour when empty."""

import asyncio

import pytest
from pydantic import ValidationError

from comet.core.models import AppSettings, settings
from comet.scrapers import manager as manager_module
from comet.scrapers.manager import ScraperManager
from comet.scrapers.models import ScrapeRequest


def _request(context="live"):
    return ScrapeRequest(
        media_type="movie",
        media_id="tt1",
        media_only_id="tt1",
        title="T",
        context=context,
    )


def _set_overrides(monkeypatch, value):
    monkeypatch.setattr(settings, "SCRAPER_TIMEOUT_OVERRIDES", value)


# --- settings parsing ------------------------------------------------------


def test_default_is_empty():
    assert AppSettings().SCRAPER_TIMEOUT_OVERRIDES == {}


def test_env_json_is_parsed_and_normalised(monkeypatch):
    monkeypatch.setenv(
        "SCRAPER_TIMEOUT_OVERRIDES",
        '{"MediaFusionScraper": 12, " Torrentio:LIVE ": "7.5"}',
    )
    assert AppSettings().SCRAPER_TIMEOUT_OVERRIDES == {
        "mediafusion": 12.0,
        "torrentio:live": 7.5,
    }


@pytest.mark.parametrize(
    "raw",
    [
        '{"mediafusion": 0}',
        '{"mediafusion": -3}',
        '{"mediafusion": "abc"}',
        '{"mediafusion": true}',
        '{"mediafusion": NaN}',
        '{"mediafusion:weekly": 5}',
        '{"a:b:c": 5}',
        '{"": 5}',
        '{"MediaFusion": 5, "mediafusionscraper": 6}',
        "[1, 2]",
    ],
)
def test_bad_values_fail_at_settings_load(monkeypatch, raw):
    monkeypatch.setenv("SCRAPER_TIMEOUT_OVERRIDES", raw)
    with pytest.raises((ValidationError, ValueError)):
        AppSettings()


def test_unparseable_json_fails_at_settings_load(monkeypatch):
    monkeypatch.setenv("SCRAPER_TIMEOUT_OVERRIDES", "{not json")
    with pytest.raises(Exception):
        AppSettings()


# --- resolver ---------------------------------------------------------------


def test_resolver_empty_map_returns_none(monkeypatch):
    _set_overrides(monkeypatch, {})
    assert ScraperManager._resolve_timeout("MediaFusion", "live") is None


def test_resolver_plain_key_hit_and_miss(monkeypatch):
    _set_overrides(monkeypatch, {"mediafusion": 12.0})
    assert ScraperManager._resolve_timeout("MediaFusion", "live") == 12.0
    assert ScraperManager._resolve_timeout("MediaFusion", "background") == 12.0
    assert ScraperManager._resolve_timeout("Torrentio", "live") is None


def test_resolver_context_key_wins_over_plain(monkeypatch):
    _set_overrides(monkeypatch, {"mediafusion": 30.0, "mediafusion:live": 8.0})
    assert ScraperManager._resolve_timeout("MediaFusion", "live") == 8.0
    assert ScraperManager._resolve_timeout("MediaFusion", "background") == 30.0


def test_resolver_context_only_key_does_not_cap_other_context(monkeypatch):
    _set_overrides(monkeypatch, {"mediafusion:live": 8.0})
    assert ScraperManager._resolve_timeout("MediaFusion", "background") is None


def test_resolver_normalises_scraper_name(monkeypatch):
    _set_overrides(monkeypatch, {"mediafusion": 12.0})
    for name in ("MediaFusion", "mediafusion", "MEDIAFUSIONScraper"):
        assert ScraperManager._resolve_timeout(name, "live") == 12.0


def test_unknown_scraper_in_overrides_fails_startup(monkeypatch):
    _set_overrides(monkeypatch, {"mediafusoin": 12.0})
    with pytest.raises(ValueError, match="mediafusoin"):
        ScraperManager()


def test_known_scraper_in_overrides_passes_startup(monkeypatch):
    _set_overrides(monkeypatch, {"mediafusion:live": 12.0, "torrentio": 5.0})
    ScraperManager()


# --- behaviour through scrape_all -------------------------------------------


def _result(tag):
    return {"title": tag, "infoHash": tag}


class FastFakeScraper:
    impersonate = None

    def __init__(self, manager, client, *args):
        pass

    async def scrape(self, request):
        return [_result("fast")]


class SlowFakeScraper:
    impersonate = None
    cancelled = False

    def __init__(self, manager, client, *args):
        pass

    async def scrape(self, request):
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            SlowFakeScraper.cancelled = True
            raise
        return [_result("slow")]


class NapFakeScraper:
    """Takes 0.05s: finishes inside any sane cap, outside a tiny one."""

    impersonate = None

    def __init__(self, manager, client, *args):
        pass

    async def scrape(self, request):
        await asyncio.sleep(0.05)
        return [_result("nap")]


@pytest.fixture
def fake_manager(monkeypatch):
    SlowFakeScraper.cancelled = False
    for key in ("SCRAPE_FASTFAKE", "SCRAPE_SLOWFAKE", "SCRAPE_NAPFAKE"):
        monkeypatch.setattr(settings, key, True, raising=False)
    manager = ScraperManager()
    manager.scrapers = {
        "FastFakeScraper": FastFakeScraper,
        "NapFakeScraper": NapFakeScraper,
    }
    return manager


async def _collect(manager, context="live"):
    return {name: results async for name, results in manager.scrape_all(_request(context))}


@pytest.mark.asyncio
async def test_slow_scraper_cut_at_override_fast_results_kept(
    monkeypatch, fake_manager
):
    fake_manager.scrapers["SlowFakeScraper"] = SlowFakeScraper
    _set_overrides(monkeypatch, {"slowfake": 0.1})
    warnings = []
    monkeypatch.setattr(
        manager_module.logger, "warning", lambda msg, *a, **k: warnings.append(msg)
    )

    loop = asyncio.get_running_loop()
    started = loop.time()
    collected = await _collect(fake_manager)
    elapsed = loop.time() - started

    assert elapsed < 2  # not the 5s the slow scraper wanted
    assert collected["FastFake"] == [_result("fast")]
    assert collected["NapFake"] == [_result("nap")]
    assert collected["SlowFake"] == []
    assert SlowFakeScraper.cancelled is True
    timeout_lines = [w for w in warnings if "timed out" in w]
    assert len(timeout_lines) == 1
    assert "SlowFake" in timeout_lines[0] and "0.1s" in timeout_lines[0]
    assert not [w for w in warnings if "failed" in w]


@pytest.mark.asyncio
async def test_override_longer_than_runtime_does_not_cut(monkeypatch, fake_manager):
    _set_overrides(monkeypatch, {"napfake": 2.0})
    collected = await _collect(fake_manager)
    assert collected["NapFake"] == [_result("nap")]


@pytest.mark.asyncio
async def test_context_key_applies_only_to_its_context(monkeypatch, fake_manager):
    _set_overrides(monkeypatch, {"napfake:background": 0.01})
    live = await _collect(fake_manager, "live")
    background = await _collect(fake_manager, "background")
    assert live["NapFake"] == [_result("nap")]
    assert background["NapFake"] == []


@pytest.mark.asyncio
async def test_scraper_error_is_still_reported_as_failure(monkeypatch, fake_manager):
    class BoomFakeScraper(FastFakeScraper):
        async def scrape(self, request):
            raise TimeoutError("http client timeout")

    monkeypatch.setattr(settings, "SCRAPE_BOOMFAKE", True, raising=False)
    fake_manager.scrapers["BoomFakeScraper"] = BoomFakeScraper
    _set_overrides(monkeypatch, {"boomfake": 5.0})
    warnings = []
    monkeypatch.setattr(
        manager_module.logger, "warning", lambda msg, *a, **k: warnings.append(msg)
    )
    collected = await _collect(fake_manager)
    assert collected["BoomFake"] == []
    assert any("BoomFake failed" in w for w in warnings)
    assert not any("timed out" in w for w in warnings)


# --- empty map = old path -----------------------------------------------------


@pytest.mark.asyncio
async def test_empty_map_takes_old_path(monkeypatch, fake_manager):
    _set_overrides(monkeypatch, {})

    def forbidden(*args, **kwargs):
        raise AssertionError("asyncio.timeout must not be used when the map is empty")

    monkeypatch.setattr(manager_module.asyncio, "timeout", forbidden)

    passed = []
    original = fake_manager._scrape_wrapper

    def spy(name, scraper, request, timeout=None):
        passed.append(timeout)
        return original(name, scraper, request, timeout)

    monkeypatch.setattr(fake_manager, "_scrape_wrapper", spy)

    collected = await _collect(fake_manager)
    assert collected == {"FastFake": [_result("fast")], "NapFake": [_result("nap")]}
    assert passed == [None, None]
