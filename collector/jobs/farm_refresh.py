"""Shared on-demand queue for farm_cache.

Default: individual GET through the existing shared RateLimiter.
Opt-in: one bounded legacy target-ID POST per run, with explicit provenance,
deferred/capped single fallback, and no fabricated negative answers.
Only a documented single-farm HTTP 404 can populate the negative cache.
"""
import logging
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import httpx

from collector import config, db, sfl_api
from collector.runs import tracked_run

log = logging.getLogger(__name__)

MAX_ATTEMPTS = 3
NOT_FOUND_TTL_SEC = 3600
_NOT_FOUND_MAX_SIZE = 10_000
_not_found_until: dict[int, float] = {}

# The deprecated endpoint may disappear. Circuit breaker is process-local:
# during the pause only the bounded single fallback is used.
BATCH_PAUSE_SEC = 900
_batch_paused_until = 0.0
_DEPRECATED_OR_UNSUPPORTED = {400, 404, 405, 410, 413, 422, 501}


def is_known_missing(farm_id: int) -> bool:
    until = _not_found_until.get(farm_id)
    if until is None:
        return False
    if until < time.monotonic():
        del _not_found_until[farm_id]
        return False
    return True


def mark_missing(farm_id: int) -> None:
    if len(_not_found_until) >= _NOT_FOUND_MAX_SIZE:
        _not_found_until.clear()
    _not_found_until[farm_id] = time.monotonic() + NOT_FOUND_TTL_SEC


async def _claim(pool) -> list[tuple[int, int]]:
    """Claim the due IDs only; a future requested_at represents backoff."""
    limit = config.FARM_REFRESH_BATCH
    if config.FARM_REFRESH_USE_BATCH:
        limit = min(limit, config.FARM_REFRESH_BATCH_SIZE)
    rows = await pool.fetch(
        """
        DELETE FROM farm_refresh_queue
        WHERE farm_id IN (
            SELECT farm_id FROM farm_refresh_queue
            WHERE requested_at <= now()
            ORDER BY requested_at, farm_id
            LIMIT $1
        )
        RETURNING farm_id, attempts
        """,
        limit,
    )
    return [(r["farm_id"], r["attempts"]) for r in rows]


async def _requeue(pool, farm_id: int, attempts: int, *, delay_sec: int = 0,
                   consume_attempt: bool = True) -> None:
    next_attempt = attempts + int(consume_attempt)
    if next_attempt >= MAX_ATTEMPTS:
        log.warning("farm_refresh: ферма %s не обновилась за %d попытки, выбывает из очереди",
                    farm_id, next_attempt)
        return
    await pool.execute(
        """
        INSERT INTO farm_refresh_queue (farm_id, attempts, requested_at)
        VALUES ($1, $2, now() + make_interval(secs => $3::double precision))
        ON CONFLICT (farm_id) DO UPDATE SET
          attempts = GREATEST(farm_refresh_queue.attempts, EXCLUDED.attempts),
          requested_at = GREATEST(farm_refresh_queue.requested_at, EXCLUDED.requested_at)
        """,
        farm_id, next_attempt, max(0, delay_sec),
    )


async def _save(pool, farm_id: int, data: dict, observed_at: datetime | None = None) -> None:
    # In a batch, database updated_at is exactly the actual response observation
    # time stored in _collector.observedAt. It is not game updatedAt.
    await pool.execute(
        """
        INSERT INTO farm_cache (farm_id, data, tracked, first_seen, last_requested_at, updated_at)
        VALUES ($1, $2, true, now(), now(), COALESCE($3::timestamptz, now()))
        ON CONFLICT (farm_id) DO UPDATE
            SET data = EXCLUDED.data, updated_at = EXCLUDED.updated_at, is_refreshing = false
        WHERE farm_cache.updated_at <= EXCLUDED.updated_at OR farm_cache.updated_at IS NULL
        """,
        farm_id, data, observed_at,
    )


async def refresh_one(pool, farm_id: int) -> bool:
    """Single API call. False only for a documented single-farm 404."""
    try:
        data = await sfl_api.get_farm(farm_id)
    except httpx.HTTPError:
        log.warning("farm_refresh: ошибка API для фермы %s", farm_id, exc_info=True)
        raise
    if data is None:
        mark_missing(farm_id)
        log.info("farm_refresh: ферма %s не найдена в SFL (отрицательный кэш на час)", farm_id)
        return False
    if not isinstance(data, dict) or not isinstance(data.get("farm"), dict) or not data["farm"]:
        raise ValueError("invalid single farm response")
    await _save(pool, farm_id, data)
    return True


def _retry_delay(attempts: int, exc: Exception | None = None) -> int:
    delay = max(15, config.FARM_REFRESH_POLL_SEC) * (2 ** min(attempts, 4))
    if isinstance(exc, httpx.HTTPStatusError):
        retry = exc.response.headers.get("Retry-After")
        if retry:
            try:
                delay = max(delay, int(retry))
            except ValueError:
                try:
                    parsed = parsedate_to_datetime(retry)
                    if parsed.tzinfo is None:
                        parsed = parsed.replace(tzinfo=timezone.utc)
                    delay = max(delay, int((parsed - datetime.now(timezone.utc)).total_seconds()) + 1)
                except (ValueError, TypeError, OverflowError):
                    pass
    return min(delay, 3600)


def _batch_can_fallback(exc: Exception) -> bool:
    return isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code in _DEPRECATED_OR_UNSUPPORTED


async def _singles(pool, work: list[tuple[int, int]], stats: dict, *, bounded: bool) -> None:
    """Do not burn a queue attempt if work is merely deferred by the cap."""
    limit = config.FARM_REFRESH_SINGLE_FALLBACK_MAX if bounded else len(work)
    for i, (farm_id, attempts) in enumerate(work):
        if i >= limit:
            await _requeue(pool, farm_id, attempts, delay_sec=max(15, config.FARM_REFRESH_POLL_SEC),
                           consume_attempt=False)
            stats["deferred"] += 1
            continue
        try:
            if await refresh_one(pool, farm_id):
                stats["ok"] += 1
            else:
                stats["missing"] += 1
        except Exception as exc:
            stats["failed"] += 1
            await _requeue(pool, farm_id, attempts, delay_sec=_retry_delay(attempts, exc) if bounded else 0)
            # If even the single endpoint is throttled/unavailable, don't
            # compound requests in this run. Requeue all remaining unchanged.
            if bounded and isinstance(exc, httpx.HTTPStatusError) and (
                exc.response.status_code in {401, 403, 429} or exc.response.status_code >= 500
            ):
                for pending, retries in work[i + 1:]:
                    await _requeue(pool, pending, retries, delay_sec=_retry_delay(retries, exc),
                                   consume_attempt=False)
                    stats["deferred"] += 1
                break


async def _process_batch(pool, work: list[tuple[int, int]], stats: dict) -> None:
    global _batch_paused_until
    # Existing retry entries have already had a failed/partial observation.
    # Resolve them with GET; absence in batch has no negative semantics.
    fresh = [(fid, attempts) for fid, attempts in work if attempts == 0]
    retries = [(fid, attempts) for fid, attempts in work if attempts > 0]
    if len(fresh) < 2 or time.monotonic() < _batch_paused_until:
        await _singles(pool, retries + fresh, stats, bounded=True)
        return

    stats["batch_calls"] += 1
    try:
        result = await sfl_api.observe_farms_batch([fid for fid, _ in fresh])
    except Exception as exc:
        stats["batch_errors"] += 1
        if _batch_can_fallback(exc):
            _batch_paused_until = time.monotonic() + BATCH_PAUSE_SEC
            log.warning("farm_refresh: legacy batch недоступен, пауза %s с", BATCH_PAUSE_SEC)
            await _singles(pool, retries + fresh, stats, bounded=True)
        else:
            # 429 has exhausted _request's retries. Never immediately fan out
            # into N more calls; auth, transport and 5xx likewise get backoff.
            for fid, attempts in work:
                await _requeue(pool, fid, attempts, delay_sec=_retry_delay(attempts, exc))
                stats["failed"] += 1
        return

    stats["batch_skipped"] += len(result.skipped)
    stats["batch_unresolved"] += len(result.unresolved)
    unresolved = []
    for fid, attempts in fresh:
        if fid not in result.farms:
            # Schedule a single GET, and never count skipped/absent as 404.
            # Mark as a retry so the next run doesn't repeat the same batch.
            unresolved.append((fid, attempts + 1))
            continue
        try:
            await _save(pool, fid, result.farms[fid], result.observed_at)
            stats["ok"] += 1
            stats["batch_saved"] += 1
        except Exception as exc:
            stats["failed"] += 1
            await _requeue(pool, fid, attempts, delay_sec=_retry_delay(attempts, exc))
    await _singles(pool, retries + unresolved, stats, bounded=True)


async def run() -> dict:
    pool = await db.get_pool()
    claimed = await _claim(pool)
    if not claimed:
        return {"skipped": "queue_empty"}

    async with tracked_run(pool, "farm_refresh") as stats:
        stats.update(ok=0, missing=0, failed=0, deferred=0, batch_calls=0,
                     batch_errors=0, batch_saved=0, batch_skipped=0, batch_unresolved=0)
        work = []
        for farm_id, attempts in claimed:
            if is_known_missing(farm_id):
                stats["missing"] += 1
            else:
                work.append((farm_id, attempts))
        if config.FARM_REFRESH_USE_BATCH:
            await _process_batch(pool, work, stats)
        else:
            await _singles(pool, work, stats, bounded=False)
        stats["queue_left"] = await pool.fetchval("SELECT count(*) FROM farm_refresh_queue")
        log.info("farm_refresh: ok=%d missing=%d failed=%d deferred=%d batch_saved=%d",
                 stats["ok"], stats["missing"], stats["failed"], stats["deferred"], stats["batch_saved"])
        return stats
