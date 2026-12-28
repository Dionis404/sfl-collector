"""Leased, prioritized, adaptive refresh queue. Opt-in only; one shared limiter."""
from dataclasses import dataclass
from datetime import datetime, timezone
import logging
import time
import uuid

import httpx

from collector import config, db, sfl_api
from collector.jobs import farm_refresh as legacy
from collector.runs import tracked_run

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Claim:
    farm_id: int
    attempts: int
    batch_misses: int
    token: str
    priority: int


class BatchSizer:
    """Shrink on a partial payload; cautiously grow only after a full batch."""
    def __init__(self, initial=20, ceiling=40):
        self.ceiling=max(2,min(100,ceiling))
        self.target=max(2,min(self.ceiling,initial))

    def observe(self, requested, returned, skipped):
        if skipped and 0<returned<requested:
            self.target=max(2,min(self.target,returned))
        elif returned==requested==self.target:
            self.target=min(self.ceiling,self.target+2)
        return self.target


_sizer: BatchSizer | None = None
_batch_paused_until = 0.0
LEASE_SEC = 300
MAX_BATCH_MISSES = 3


async def claim(pool, size):
    token=uuid.uuid4().hex
    rows=await pool.fetch("""
        WITH due AS (
          SELECT farm_id FROM farm_refresh_queue
          WHERE requested_at<=now() AND (lease_until IS NULL OR lease_until<=now())
          ORDER BY (CASE WHEN created_at<=now()-interval '2 minutes' THEN 3 ELSE priority END) DESC,
                   created_at, farm_id
          LIMIT $1 FOR UPDATE SKIP LOCKED
        )
        UPDATE farm_refresh_queue q SET lease_token=$2,lease_until=now()+make_interval(secs=>$3)
        FROM due WHERE q.farm_id=due.farm_id
        RETURNING q.farm_id,q.attempts,q.batch_misses,q.priority
    """,size,token,LEASE_SEC)
    return [Claim(r["farm_id"],r["attempts"],r["batch_misses"],token,r["priority"]) for r in rows]


async def release(pool,c,*,delay=0,attempt=False,miss=False):
    # Only the owning lease may mutate the row. Preserve original enqueue age
    # and priority (a new request can promote it without bypassing backoff).
    if c.attempts+int(attempt)>=legacy.MAX_ATTEMPTS:
        # Keep the error out of a hot loop. Another genuine request can be
        # serviced after cooldown; don't lose a farm forever on a 429.
        delay=max(delay,300)
        attempts=0
    else:
        attempts=c.attempts+int(attempt)
    await pool.execute("""
        UPDATE farm_refresh_queue SET requested_at=now()+make_interval(secs=>$3::double precision),
          attempts=$4,batch_misses=$5,lease_until=NULL,lease_token=NULL
        WHERE farm_id=$1 AND lease_token=$2
    """,c.farm_id,c.token,float(delay),attempts,c.batch_misses+int(miss))


async def done(pool,c):
    await pool.execute("DELETE FROM farm_refresh_queue WHERE farm_id=$1 AND lease_token=$2",c.farm_id,c.token)


async def save(pool,c,data,observed_at):
    # The timestamp is the observation time, never an old game save timestamp.
    # Cache and queue deletion are atomic. If the lease has expired and another
    # worker owns it, don't write or acknowledge its job.
    async with pool.acquire() as conn, conn.transaction():
        owns=await conn.fetchval("SELECT 1 FROM farm_refresh_queue WHERE farm_id=$1 AND lease_token=$2 FOR UPDATE",c.farm_id,c.token)
        if not owns:
            return False
        await legacy._save(conn,c.farm_id,data,observed_at)
        await done(conn,c)
        return True


async def single(pool,c,stats):
    stats["single_calls"]+=1
    try:
        data=await sfl_api.get_farm(c.farm_id)
        if data is None:
            legacy.mark_missing(c.farm_id)
            await done(pool,c)
            stats["missing"]+=1
        elif isinstance(data,dict) and isinstance(data.get("farm"),dict) and data["farm"]:
            if await save(pool,c,data,datetime.now(timezone.utc)):
                stats["ok"]+=1
        else:
            raise ValueError("invalid single farm response")
        return True
    except Exception as exc:
        stats["failed"]+=1
        await release(pool,c,delay=legacy._retry_delay(c.attempts,exc),attempt=True)
        return False


async def process(pool,work,sizer,stats):
    global _batch_paused_until
    eligible=[]
    for c in work:
        if legacy.is_known_missing(c.farm_id):
            await done(pool,c);stats["missing"]+=1
        else:
            eligible.append(c)
    singles=[c for c in eligible if c.batch_misses>=MAX_BATCH_MISSES]
    batch=[c for c in eligible if c.batch_misses<MAX_BATCH_MISSES]
    if time.monotonic()<_batch_paused_until or len(batch)<2:
        singles+=batch;batch=[]
    if batch:
        stats["batch_calls"]+=1
        try:
            result=await sfl_api.observe_farms_batch([c.farm_id for c in batch])
        except Exception as exc:
            stats["batch_errors"]+=1
            if isinstance(exc,httpx.HTTPStatusError) and exc.response.status_code==413 and sizer.target>2:
                sizer.target=max(2,sizer.target//2)
                for c in batch+singles:
                    await release(pool,c,delay=15)
                    stats["deferred"]+=1
                return
            if legacy._batch_can_fallback(exc):
                _batch_paused_until=time.monotonic()+legacy.BATCH_PAUSE_SEC
                singles+=batch
            else:
                # A failed batch is backoff, never 20 immediate individual GETs.
                for c in batch+singles:
                    await release(pool,c,delay=legacy._retry_delay(c.attempts,exc),attempt=True)
                    stats["failed"]+=1
                return
        else:
            sizer.observe(len(batch),len(result.farms),len(result.skipped))
            stats["batch_returned"]+=len(result.farms)
            stats["batch_skipped"]+=len(result.skipped)
            for c in batch:
                if c.farm_id in result.farms:
                    try:
                        if await save(pool,c,result.farms[c.farm_id],result.observed_at):
                            stats["ok"]+=1
                    except Exception:
                        stats["failed"]+=1
                        await release(pool,c,delay=15,attempt=True)
                else:
                    # Response-size skips are rebatched smaller, not fanned out.
                    # Genuine missing/invalid IDs get a single GET eventually.
                    miss=True
                    await release(pool,c,delay=2,miss=miss)
                    stats["deferred"]+=1
    # At most one expensive verification/fallback per healthy batch, two
    # during a legacy outage. Never consume a retry for an unattempted record.
    limit=1 if batch and time.monotonic()>=_batch_paused_until else config.FARM_REFRESH_SINGLE_FALLBACK_MAX
    for i,c in enumerate(singles):
        if i>=limit:
            await release(pool,c,delay=2);stats["deferred"]+=1
        elif not await single(pool,c,stats):
            for rest in singles[i+1:]:
                await release(pool,rest,delay=30);stats["deferred"]+=1
            break


async def run():
    global _sizer
    if _sizer is None:
        _sizer=BatchSizer(config.FARM_REFRESH_BATCH_SIZE,config.FARM_REFRESH_BATCH_MAX)
    pool=await db.get_pool()
    # Do not claim hundreds of IDs during a deprecated endpoint outage.
    size=config.FARM_REFRESH_SINGLE_FALLBACK_MAX if time.monotonic()<_batch_paused_until else _sizer.target
    head=await pool.fetchrow("""
        SELECT count(*) AS n,COALESCE(max(priority),0) AS priority,
               COALESCE(EXTRACT(EPOCH FROM now()-min(created_at)),0) AS age
        FROM farm_refresh_queue WHERE requested_at<=now() AND (lease_until IS NULL OR lease_until<=now())
    """)
    # Give a few seconds to combine nearby requests. Urgent work waits far
    # less than idle refreshes; a full batch can start immediately.
    if not head["n"]:
        return {"skipped":"queue_empty","due_left":0}
    if head["n"]<size and float(head["age"])<(10 if head["priority"]>=2 else 25):
        return {"skipped":"coalescing","due_left":head["n"]}
    work=await claim(pool,size)
    if not work:
        return {"skipped":"queue_empty","due_left":0}
    async with tracked_run(pool,"farm_refresh") as stats:
        stats.update(ok=0,missing=0,failed=0,deferred=0,batch_calls=0,batch_errors=0,batch_returned=0,batch_skipped=0,single_calls=0)
        await process(pool,work,_sizer,stats)
        stats["batch_target"]=_sizer.target
        stats["due_left"]=await pool.fetchval("SELECT count(*) FROM farm_refresh_queue WHERE requested_at<=now() AND (lease_until IS NULL OR lease_until<=now())")
        stats["queue_left"]=await pool.fetchval("SELECT count(*) FROM farm_refresh_queue")
        log.info("scaled farm refresh %s",stats)
        return stats
