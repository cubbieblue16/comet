"""Fire-and-forget cache writes are owned tasks: held until done, failures
logged (not raised), and drained at shutdown."""

import asyncio
from unittest.mock import MagicMock

import pytest

import comet.services.debrid_cache as debrid_cache


@pytest.fixture(autouse=True)
def _clean_task_set():
    debrid_cache._cache_write_tasks.clear()
    yield
    debrid_cache._cache_write_tasks.clear()


@pytest.mark.asyncio
async def test_scheduled_task_is_held_until_done_then_removed():
    release = asyncio.Event()

    async def write():
        await release.wait()

    task = debrid_cache.schedule_background_write(write(), name="t")
    await asyncio.sleep(0)

    assert task in debrid_cache._cache_write_tasks
    assert not task.done()

    release.set()
    await task
    await asyncio.sleep(0)  # let the done callback run

    assert task not in debrid_cache._cache_write_tasks
    assert not debrid_cache._cache_write_tasks


@pytest.mark.asyncio
async def test_task_exception_is_logged_and_does_not_propagate(monkeypatch):
    fake_logger = MagicMock()
    monkeypatch.setattr(debrid_cache, "logger", fake_logger)

    async def boom():
        raise RuntimeError("database unavailable")

    task = debrid_cache.schedule_background_write(boom(), name="boom")
    await asyncio.wait([task])
    await asyncio.sleep(0)

    assert not debrid_cache._cache_write_tasks
    fake_logger.warning.assert_called_once()
    assert "database unavailable" in fake_logger.warning.call_args.args[0]

    # Draining after a failed write must not raise either.
    await debrid_cache.shutdown_cache_writes()


@pytest.mark.asyncio
async def test_shutdown_waits_for_pending_write():
    started = asyncio.Event()
    release = asyncio.Event()
    finished = []

    async def write():
        started.set()
        await release.wait()
        finished.append(True)

    task = debrid_cache.schedule_background_write(write(), name="slow")
    await started.wait()

    shutdown = asyncio.create_task(debrid_cache.shutdown_cache_writes())
    await asyncio.sleep(0)
    assert not shutdown.done()

    release.set()
    await shutdown

    assert finished == [True]
    assert task.done()
    assert not debrid_cache._cache_write_tasks


@pytest.mark.asyncio
async def test_shutdown_timeout_cancels_stuck_write():
    async def stuck():
        await asyncio.Event().wait()

    task = debrid_cache.schedule_background_write(stuck(), name="stuck")
    await asyncio.sleep(0)

    await debrid_cache.shutdown_cache_writes(timeout=0.01)

    assert task.cancelled()
    assert not debrid_cache._cache_write_tasks


@pytest.mark.asyncio
async def test_schedule_cache_availability_passes_negative_verdict_args(monkeypatch):
    captured = {}

    async def fake_cache_availability(service, availability, **kwargs):
        captured["call"] = (service, availability, kwargs)

    monkeypatch.setattr(debrid_cache, "cache_availability", fake_cache_availability)

    task = debrid_cache.schedule_cache_availability(
        "realdebrid",
        [{"info_hash": "aaa"}],
        queried_info_hashes=["aaa", "bbb"],
        season=1,
        episode=2,
    )
    await task

    assert captured["call"] == (
        "realdebrid",
        [{"info_hash": "aaa"}],
        {"queried_info_hashes": ["aaa", "bbb"], "season": 1, "episode": 2},
    )
    assert task.get_name() == "debrid-cache:realdebrid"
