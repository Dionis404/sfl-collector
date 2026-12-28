"""Shared conservative SFL API budget. Copied verbatim into Goblin Bot.
Only normalized operations/status/durations are persisted, never IDs or keys.
"""
import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import logging
import math
import time
import uuid

log=logging.getLogger(__name__)
LOCK=0x60B13
SCOPE="community"
MIN_INTERVAL=10.0


def retry_after_seconds(value, default=10):
    if value is not None:
        try:
            v=float(value)
            if math.isfinite(v):return max(default,v)
        except (ValueError,TypeError):
            try:
                dt=parsedate_to_datetime(value)
                if dt.tzinfo is None:dt=dt.replace(tzinfo=timezone.utc)
                return max(default,(dt-datetime.now(timezone.utc)).total_seconds())
            except (TypeError,ValueError,OverflowError):
                pass
    return default


@dataclass
class Attempt:
    status:int=0
    retry_after:float=0

    def result(self,status,retry_after=None):
        self.status=int(status)
        if self.status==429:
            self.retry_after=retry_after_seconds(retry_after,10)


@asynccontextmanager
async def budget(pool,service,operation,*,interval=MIN_INTERVAL,priority=0):
    """Serialize real calls across processes with three priority lanes.
    2: interactive/notification farm; 1: prices; 0: everything else.
    Aged tickets promote above new work so background never starves.
    """
    interval=max(MIN_INTERVAL,float(interval))
    priority=max(0,min(2,int(priority)))
    before=time.monotonic()
    ticket=uuid.uuid4().hex
    async with pool.acquire() as conn:
        locked=False
        await conn.execute("""
            INSERT INTO sfl_api_waiter(ticket,priority,expires_at)
            VALUES($1,$2,clock_timestamp()+interval '30 seconds')
        """,ticket,priority)
        heartbeat=time.monotonic()+10
        try:
            while True:
                if time.monotonic()>=heartbeat:
                    await conn.execute("""
                        INSERT INTO sfl_api_waiter(ticket,priority,expires_at)
                        VALUES($1,$2,clock_timestamp()+interval '30 seconds')
                        ON CONFLICT(ticket) DO UPDATE SET expires_at=EXCLUDED.expires_at
                    """,ticket,priority)
                    heartbeat=time.monotonic()+10
                locked=await conn.fetchval("SELECT pg_try_advisory_lock($1)",LOCK)
                if locked:
                    await conn.execute("DELETE FROM sfl_api_waiter WHERE expires_at<=clock_timestamp()")
                    # Waiting for the budget does not hold the advisory lock.
                    # Thus a late-arriving farm can overtake a news request.
                    winner=await conn.fetchval("""
                        SELECT ticket FROM sfl_api_waiter
                        ORDER BY (CASE WHEN created_at<=clock_timestamp()-interval '2 minutes' THEN 3 ELSE priority END) DESC,
                           created_at,ticket LIMIT 1
                    """)
                    await conn.execute("INSERT INTO sfl_api_budget(scope) VALUES($1) ON CONFLICT DO NOTHING",SCOPE)
                    wait=await conn.fetchval("SELECT GREATEST(0,EXTRACT(EPOCH FROM next_at-clock_timestamp())) FROM sfl_api_budget WHERE scope=$1",SCOPE)
                    if winner==ticket and (not wait or float(wait)<=0):
                        await conn.execute("DELETE FROM sfl_api_waiter WHERE ticket=$1",ticket)
                        await conn.execute("UPDATE sfl_api_budget SET next_at=clock_timestamp()+make_interval(secs=>$2::double precision) WHERE scope=$1",SCOPE,interval)
                        break
                    await conn.execute("SELECT pg_advisory_unlock($1)",LOCK)
                    locked=False
                await asyncio.sleep(.5)
            at=time.monotonic()
            attempt=Attempt()
            try:
                yield attempt
            finally:
                elapsed=max(0,int((time.monotonic()-at)*1000))
                waited=max(0,int((at-before)*1000))
                await conn.execute("UPDATE sfl_api_budget SET next_at=GREATEST(next_at,clock_timestamp()+make_interval(secs=>$2::double precision)) WHERE scope=$1",SCOPE,max(interval,attempt.retry_after))
                try:
                    await conn.execute("""
                        INSERT INTO sfl_api_usage_minute(minute,service,operation,status,requests,elapsed_ms,waited_ms)
                        VALUES(date_trunc('minute',clock_timestamp()),$1,$2,$3,1,$4,$5)
                        ON CONFLICT(minute,service,operation,status) DO UPDATE SET
                          requests=sfl_api_usage_minute.requests+1,
                          elapsed_ms=sfl_api_usage_minute.elapsed_ms+EXCLUDED.elapsed_ms,
                          waited_ms=sfl_api_usage_minute.waited_ms+EXCLUDED.waited_ms
                    """,service,operation,attempt.status,elapsed,waited)
                except Exception:
                    log.warning("SFL API metrics write failed",exc_info=False)
        finally:
            try:
                await conn.execute("DELETE FROM sfl_api_waiter WHERE ticket=$1",ticket)
            finally:
                if locked:
                    await conn.execute("SELECT pg_advisory_unlock($1)",LOCK)
