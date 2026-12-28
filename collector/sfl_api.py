"""
Клиент SFL Community API — ЕДИНСТВЕННАЯ точка, через которую коллектор
ходит в API.

Лимит community API считается по IP (~1 запрос / 5 с, при перегрузе 1 / 10 с),
поэтому все запросы процесса идут через один RateLimiter: не чаще одного
раза в API_MIN_INTERVAL_SEC и строго по одному. На 429 — пауза с ростом
и повтор. Файлы ночного дампа (CDN) лимитом не ограничены и идут мимо него.
"""
import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone

import httpx

from collector import config, db
from collector.shared_api_budget import budget, retry_after_seconds

log = logging.getLogger(__name__)


class RateLimiter:
    """Не чаще одного запроса раз в `min_interval` секунд и по одному за раз."""

    def __init__(self, min_interval: float):
        self._min_interval = min_interval
        self._lock = asyncio.Lock()
        self._last = 0.0

    async def __aenter__(self):
        await self._lock.acquire()
        wait = self._min_interval - (time.monotonic() - self._last)
        if wait > 0:
            await asyncio.sleep(wait)
        return self

    async def __aexit__(self, *exc):
        self._last = time.monotonic()
        self._lock.release()


# A small local priority lane: every fourth urgent acquisition allows one
# background waiter, preventing long history jobs from starving.
API_PRIORITY: ContextVar[int] = ContextVar("sfl_api_priority",default=0)


class PriorityRateLimiter:
    def __init__(self,min_interval):
        self.interval=min_interval
        self.condition=asyncio.Condition()
        self.pending=[]
        self.active=False
        self.high_streak=0
        self.medium_streak=0
        self.next_at=0.0

    def defer(self,seconds):
        self.next_at=max(self.next_at,time.monotonic()+seconds)

    @asynccontextmanager
    async def slot(self,priority):
        ticket=(object(),int(priority))
        async with self.condition:
            self.pending.append(ticket)
            try:
                def chosen():
                    if self.active:return False
                    high=[t for t in self.pending if t[1]>=2]
                    medium=[t for t in self.pending if t[1]==1]
                    low=[t for t in self.pending if t[1]==0]
                    if high and (not (medium or low) or self.high_streak<4):
                        winner=high[0]
                    elif medium and (not low or self.medium_streak<2):
                        winner=medium[0]
                    elif low:
                        winner=low[0]
                    else:
                        winner=high[0]
                    return winner is ticket
                await self.condition.wait_for(chosen)
                self.pending.remove(ticket)
                self.active=True
                self.high_streak=self.high_streak+1 if priority>=2 else 0
                if priority==1:self.medium_streak+=1
                elif priority==0:self.medium_streak=0
            except BaseException:
                if ticket in self.pending:self.pending.remove(ticket)
                self.condition.notify_all()
                raise
        try:
            wait=self.next_at-time.monotonic()
            if wait>0:await asyncio.sleep(wait)
            yield
        finally:
            async with self.condition:
                self.defer(self.interval)
                self.active=False
                self.condition.notify_all()


class SflApiError(Exception):
    pass


_limiter = RateLimiter(config.API_MIN_INTERVAL_SEC)
_priority_limiter = PriorityRateLimiter(config.API_MIN_INTERVAL_SEC)
_client: httpx.AsyncClient | None = None


def _get_client() -> httpx.AsyncClient:
    global _client
    if _client is None:
        if not config.SFL_API_KEY:
            raise SflApiError("SFL_API_KEY не задан")
        _client = httpx.AsyncClient(
            base_url=config.SFL_API_BASE,
            headers={"x-api-key": config.SFL_API_KEY},
            timeout=config.API_TIMEOUT_SEC,
            proxy=config.SFL_PROXY,
        )
    return _client


async def close() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


def _operation(path,kwargs):
    if path.startswith("/community/farms/"):return "farm_single"
    if path=="/community/getFarms":return "farm_batch"
    if path=="/community/data":
        key=kwargs.get("params",{}).get("type")
        return key if key in {"marketplaceActivity","ticketLeaderboard","auctions","auctionResults","nightlyDump","discordAnnouncements","tradeable","pets","raffles","raffleResults","marksLeaderboard","statsLeaderboard","marketplaceProfile"} else "data_other"
    return "community_other"


@asynccontextmanager
async def _local_slot():
    if config.FARM_REFRESH_SCALED:
        async with _priority_limiter.slot(API_PRIORITY.get()):
            yield
    else:
        async with _limiter:
            yield


async def _request(method: str, path: str, **kwargs) -> httpx.Response:
    client = _get_client()
    for attempt in range(1, config.API_MAX_RETRIES + 1):
        async with _local_slot():
            if config.SFL_SHARED_API_BUDGET:
                async with budget(await db.get_pool(),"collector",_operation(path,kwargs),interval=config.API_MIN_INTERVAL_SEC,priority=API_PRIORITY.get()) as meter:
                    resp = await client.request(method,path,**kwargs)
                    meter.result(resp.status_code,resp.headers.get("Retry-After"))
            else:
                resp = await client.request(method, path, **kwargs)
            if resp.status_code==429 and config.FARM_REFRESH_SCALED:
                _priority_limiter.defer(retry_after_seconds(resp.headers.get("Retry-After"),config.API_RETRY_BASE_SEC*attempt))
        if resp.status_code != 429:
            return resp
        wait = retry_after_seconds(resp.headers.get("Retry-After"),config.API_RETRY_BASE_SEC*attempt)
        log.warning("429 от SFL API (%s %s), попытка %s/%s, ждём %.0f с",
                    method, _operation(path,kwargs), attempt, config.API_MAX_RETRIES, wait)
        await asyncio.sleep(wait)
    return resp


# --- Одна ферма ---

async def get_farm(farm_id: int) -> dict | None:
    """Ответ /community/farms/{id} целиком ({farm, id, nft_id, updatedAt, ...}) или None."""
    resp = await _request("GET", f"/community/farms/{farm_id}")
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    return resp.json()


# --- Пачка ферм по id (legacy getFarms, до 100 id) ---

async def _get_farms_once(ids: list[int]) -> tuple[dict[str, dict], list[int]]:
    resp = await _request("POST", "/community/getFarms", json={"ids": ids})
    resp.raise_for_status()
    data = resp.json()
    return data.get("farms") or {}, [int(x) for x in data.get("skipped") or []]


@dataclass(frozen=True)
class FarmBatchObservation:
    # Observation time is ours (response received), NOT SFL game-save updatedAt.
    observed_at: datetime
    farms: dict[int, dict]
    skipped: frozenset[int]
    unresolved: frozenset[int]


async def observe_farms_batch(ids: list[int]) -> FarmBatchObservation:
    """ONE deprecated targeted lookup through the shared limiter.

    Unlike get_farms (top-farms analytics), this preserves observation
    provenance and does not recursively fetch, infer absence or silently
    fallback. Missing/skipped IDs are unresolved, never 404 evidence.
    The queue owns the bounded fallback and requeue policy.
    """
    if not ids or len(ids) > 100 or any(type(i) is not int or i <= 0 for i in ids) or len(ids) != len(set(ids)):
        raise ValueError("batch requires 1..100 distinct positive farm ids")
    wanted = set(ids)
    resp = await _request("POST", "/community/getFarms", json={"ids": ids})
    resp.raise_for_status()
    observed = datetime.now(timezone.utc)
    payload = resp.json()
    if not isinstance(payload, dict) or not isinstance(payload.get("farms"), dict):
        raise ValueError("invalid legacy batch response")
    raw_skipped = payload.get("skipped", [])
    if not isinstance(raw_skipped, list):
        raise ValueError("invalid legacy skipped list")

    def wanted_id(value):
        if type(value) is int:
            return value if value in wanted else None
        if isinstance(value, str) and len(value) <= 19 and value.isascii() and value.isdigit():
            candidate = int(value)
            return candidate if candidate in wanted else None
        return None

    skipped = frozenset(fid for x in raw_skipped if (fid := wanted_id(x)) is not None)
    farms: dict[int, dict] = {}
    for key, farm in payload["farms"].items():
        fid = wanted_id(key)
        # Contradictory skipped/result, malformed or unsolicited records
        # are not safe to commit as a newly observed farm.
        if fid is not None and fid not in skipped and isinstance(farm, dict) and farm:
            farms[fid] = {"id": fid, "farm": farm, "_collector": {
                "source": "community_batch", "observedAt": observed.isoformat(),
            }}
    return FarmBatchObservation(
        observed_at=observed, farms=farms, skipped=skipped,
        unresolved=frozenset(wanted - farms.keys()),
    )


async def get_farms(ids: list[int], *, fallback_single: bool = True) -> dict[int, dict]:
    """
    Фермы по списку id: {farm_id: farm_object}.

    getFarms принимает до 100 id, но ответ ограничен ~5.5 МБ — лишние фермы
    приходят в `skipped`. Их дозапрашиваем, деля пополам: вернувшиеся —
    это был лимит размера, оставшиеся в skipped поодиночке — фермы нет.

    Эндпоинт помечен deprecated: если он перестал работать (4xx/5xx),
    при fallback_single=True переходим на /community/farms/{id} по одной.
    """
    result: dict[int, dict] = {}

    async def fetch(batch: list[int]) -> None:
        farms, skipped = await _get_farms_once(batch)
        for fid, farm in farms.items():
            result[int(fid)] = farm
        if skipped and len(batch) > 1:
            half = (len(skipped) + 1) // 2
            for part in (skipped[:half], skipped[half:]):
                if part:
                    await fetch(part)

    try:
        for i in range(0, len(ids), 100):
            await fetch(ids[i:i + 100])
        return result
    except httpx.HTTPStatusError as e:
        if not fallback_single or (config.FARM_REFRESH_SCALED and e.response.status_code not in {400,404,405,410,413,422,501}):
            raise
        if config.FARM_REFRESH_SCALED:
            # A deprecated route outage must not saturate the shared budget
            # with 100–500 background requests. Nightly data remains usable.
            log.warning("legacy getFarms unavailable; background scan deferred (%s)",e.response.status_code)
            raise
        log.warning("getFarms недоступен (%s) — перехожу на запросы по одной ферме", e.response.status_code)

    for fid in ids:
        if fid in result:
            continue
        try:
            data = await get_farm(fid)
        except httpx.HTTPError:
            log.exception("Не удалось получить ферму %s", fid)
            continue
        if data:
            result[fid] = data["farm"]
    return result


# --- /community/data ---

async def get_data(type_: str, **params) -> dict | list | None:
    resp = await _request("GET", "/community/data", params={"type": type_, **params})
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    return resp.json().get("data")


async def get_ticket_leaderboard(farm_id: int, limit: int | None = None) -> dict | None:
    params = {"farmId": farm_id}
    if limit:
        params["limit"] = limit
    return await get_data("ticketLeaderboard", **params)


async def get_dump_manifest() -> list[dict]:
    return await get_data("nightlyDump") or []


# --- Ночной дамп (CDN, без ключа и без лимита) ---

class _AsyncGzipLines:
    """Потоковая распаковка gzip-ответа построчно — память не растёт с размером файла."""

    def __init__(self, resp: httpx.Response):
        self._resp = resp

    async def __aiter__(self) -> AsyncIterator[bytes]:
        import zlib

        decomp = zlib.decompressobj(16 + zlib.MAX_WBITS)  # формат gzip
        buf = b""
        async for chunk in self._resp.aiter_bytes(1 << 20):
            buf += decomp.decompress(chunk)
            *lines, buf = buf.split(b"\n")
            for line in lines:
                if line:
                    yield line
            # gzip может состоять из нескольких членов подряд
            while decomp.eof and decomp.unused_data:
                rest = decomp.unused_data
                decomp = zlib.decompressobj(16 + zlib.MAX_WBITS)
                buf += decomp.decompress(rest)
        buf += decomp.flush()
        for line in buf.split(b"\n"):
            if line:
                yield line


async def stream_dump(filename: str) -> AsyncIterator[dict]:
    """Строки дампа: {id, nftId, farm, isBlacklisted, lastActivity}."""
    url = f"{config.SFL_DUMP_BASE}/{filename}"
    async with httpx.AsyncClient(timeout=httpx.Timeout(60, read=300), proxy=config.SFL_PROXY) as client:
        async with client.stream("GET", url) as resp:
            resp.raise_for_status()
            async for line in _AsyncGzipLines(resp):
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:
                    log.warning("Битая строка в дампе, пропускаю")


__all__ = [
    "RateLimiter", "SflApiError", "close", "get_farm", "get_farms", "get_data",
    "get_ticket_leaderboard", "get_dump_manifest", "stream_dump",
]
