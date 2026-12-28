"""Synthetic collector queue coverage; never contacts SFL or Postgres."""
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import httpx
import pytest

from collector import config, sfl_api
from collector.jobs import farm_refresh as job


def response(payload=None, status=200, **headers):
    return httpx.Response(status, json=payload, headers=headers,
                          request=httpx.Request("POST", "https://example.invalid"))


def error(status, **headers):
    resp = response({}, status, **headers)
    try:
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        return exc


@pytest.fixture(autouse=True)
def reset_worker(monkeypatch):
    monkeypatch.setattr(job, "_not_found_until", {})
    monkeypatch.setattr(job, "_batch_paused_until", 0.0)
    monkeypatch.setattr(config, "FARM_REFRESH_SINGLE_FALLBACK_MAX", 2)
    monkeypatch.setattr(config, "FARM_REFRESH_POLL_SEC", 15)


def stats():
    return dict(ok=0, missing=0, failed=0, deferred=0, batch_calls=0,
                batch_errors=0, batch_saved=0, batch_skipped=0, batch_unresolved=0)


class Pool:
    def __init__(self):
        self.execute = AsyncMock()
        self.fetch = AsyncMock(return_value=[])


async def test_batch_observation_partial_and_provenance(monkeypatch):
    raw = {"inventory": {"Wood": 4}}
    req = AsyncMock(return_value=response({
        "farms": {"1": raw, "2": {"inventory": {}}, "4": {}, "999": raw},
        "skipped": ["2", 999, "1" * 10000],
    }))
    monkeypatch.setattr(sfl_api, "_request", req)
    observation = await sfl_api.observe_farms_batch([1, 2, 3, 4])
    req.assert_awaited_once_with("POST", "/community/getFarms", json={"ids": [1, 2, 3, 4]})
    assert observation.skipped == {2}
    assert observation.unresolved == {2, 3, 4}
    assert observation.farms == {1: {"id": 1, "farm": raw, "_collector": {
        "source": "community_batch", "observedAt": observation.observed_at.isoformat(),
    }}}
    assert observation.observed_at.tzinfo == timezone.utc


@pytest.mark.parametrize("ids", [[], [1, 1], [True], [-1], [None], list(range(1, 102))])
async def test_batch_invalid_ids_do_not_request(monkeypatch, ids):
    req = AsyncMock()
    monkeypatch.setattr(sfl_api, "_request", req)
    with pytest.raises(ValueError):
        await sfl_api.observe_farms_batch(ids)
    req.assert_not_called()


async def test_batch_exact_db_time_and_bounded_partial_fallback(monkeypatch):
    pool = Pool()
    req = AsyncMock(return_value=response({"farms": {"1": {"inventory": {"Wood": 1}}},
                                          "skipped": [2]}))
    monkeypatch.setattr(sfl_api, "_request", req)
    singles = AsyncMock(side_effect=[None, {"farm": {"inventory": {}}, "updatedAt": 123}])
    monkeypatch.setattr(sfl_api, "get_farm", singles)
    s = stats()
    await job._process_batch(pool, [(1, 0), (2, 0), (3, 0), (4, 0)], s)
    assert s == {**stats(), "ok": 2, "missing": 1, "deferred": 1, "batch_calls": 1,
                 "batch_saved": 1, "batch_skipped": 1, "batch_unresolved": 3}
    assert [c.args for c in singles.await_args_list] == [(2,), (3,)]
    first, single, deferred = [c.args for c in pool.execute.await_args_list]
    assert first[1] == 1
    assert datetime.fromisoformat(first[2]["_collector"]["observedAt"]) == first[3]
    assert "COALESCE($3::timestamptz, now())" in first[0]
    assert single[1:] == (3, {"farm": {"inventory": {}}, "updatedAt": 123}, None)
    assert deferred[1:] == (4, 1, 15)
    assert job.is_known_missing(2)  # proven solely by the single GET
    assert not job.is_known_missing(3) and not job.is_known_missing(4)


@pytest.mark.parametrize("status", [401, 403, 429, 500, 503])
async def test_transient_batch_error_never_fans_out(monkeypatch, status):
    pool = Pool()
    observe = AsyncMock(side_effect=error(status, **{"Retry-After": "75"}))
    single = AsyncMock()
    monkeypatch.setattr(sfl_api, "observe_farms_batch", observe)
    monkeypatch.setattr(sfl_api, "get_farm", single)
    s = stats()
    await job._process_batch(pool, [(1, 0), (2, 0), (3, 0)], s)
    single.assert_not_called()
    assert [c.args[1:] for c in pool.execute.await_args_list] == [(1, 1, 75), (2, 1, 75), (3, 1, 75)]
    assert s["failed"] == 3 and s["batch_errors"] == 1
    assert not any(job.is_known_missing(i) for i in (1, 2, 3))


async def test_legacy_endpoint_failure_circuit_breaker(monkeypatch):
    pool = Pool()
    observe = AsyncMock(side_effect=error(410))
    single = AsyncMock(return_value={"farm": {"inventory": {}}})
    monkeypatch.setattr(sfl_api, "observe_farms_batch", observe)
    monkeypatch.setattr(sfl_api, "get_farm", single)
    s = stats()
    await job._process_batch(pool, [(1, 0), (2, 0), (3, 0)], s)
    assert s["deferred"] == 1 and single.await_count == 2
    assert not job.is_known_missing(3)
    await job._process_batch(pool, [(4, 0), (5, 0), (6, 0)], stats())
    assert observe.await_count == 1 and single.await_count == 4


async def test_single_throttle_stops_remaining_fallback(monkeypatch):
    pool = Pool()
    observe = AsyncMock(return_value=sfl_api.FarmBatchObservation(
        datetime.now(timezone.utc), {}, frozenset({1, 2}), frozenset({1, 2, 3})))
    single = AsyncMock(side_effect=error(429, **{"Retry-After": "90"}))
    monkeypatch.setattr(sfl_api, "observe_farms_batch", observe)
    monkeypatch.setattr(sfl_api, "get_farm", single)
    s = stats()
    await job._process_batch(pool, [(1, 0), (2, 0), (3, 0)], s)
    single.assert_awaited_once_with(1)
    assert [c.args[1:] for c in pool.execute.await_args_list] == [(1, 2, 90), (2, 1, 90), (3, 1, 90)]
    assert not job._not_found_until


async def test_flag_off_default_single_claim_unchanged(monkeypatch):
    pool = Pool()
    monkeypatch.setattr(config, "FARM_REFRESH_USE_BATCH", False)
    monkeypatch.setattr(config, "FARM_REFRESH_BATCH", 5)
    monkeypatch.setattr(config, "FARM_REFRESH_BATCH_SIZE", 2)
    await job._claim(pool)
    assert pool.fetch.await_args.args[1] == 5
    assert "requested_at <= now()" in pool.fetch.await_args.args[0]
    data = {"farm": {"inventory": {}}, "updatedAt": 123}
    single = AsyncMock(return_value=data)
    monkeypatch.setattr(sfl_api, "get_farm", single)
    assert await job.refresh_one(pool, 1)
    assert pool.execute.await_args.args[1:] == (1, data, None)
    monkeypatch.setattr(config, "FARM_REFRESH_USE_BATCH", True)
    await job._claim(pool)
    assert pool.fetch.await_args.args[1] == 2
