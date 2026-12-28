import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from collector import sfl_api
from collector.jobs import scaled_refresh
from collector.shared_api_budget import retry_after_seconds


async def test_priority_lane_and_bounded_background_starvation():
    gate=sfl_api.PriorityRateLimiter(0)
    order=[]
    entered=asyncio.Event()
    release=asyncio.Event()

    async def occupy():
        async with gate.slot(0):
            entered.set()
            await release.wait()

    async def work(name,urgent):
        async with gate.slot(urgent):
            order.append(name)

    first=asyncio.create_task(occupy())
    await entered.wait()
    jobs=[asyncio.create_task(work("background",0)),asyncio.create_task(work("prices",1))]
    jobs += [asyncio.create_task(work(str(i),2)) for i in range(6)]
    await asyncio.sleep(0)
    release.set()
    await asyncio.gather(first,*jobs)
    assert order[:4]==["0","1","2","3"]
    assert order[4]=="prices"
    assert order.index("background")>order.index("prices")


def test_adaptive_batch_and_retry_header():
    s=scaled_refresh.BatchSizer(20,40)
    assert s.observe(20,20,0)==22
    assert s.observe(22,12,10)==12
    assert s.observe(12,12,0)==14
    assert retry_after_seconds("60",10)==60
    assert retry_after_seconds("nan",10)==10


async def test_partial_batch_requeues_not_fans_out(monkeypatch):
    s=scaled_refresh.BatchSizer(20,40)
    work=[scaled_refresh.Claim(i,0,0,"lease",2) for i in range(1,21)]
    moment=datetime.now(timezone.utc)
    payload={i:{"id":i,"farm":{"inventory":{}}} for i in range(1,13)}
    skipped=frozenset(range(13,21))
    monkeypatch.setattr(sfl_api,"observe_farms_batch",AsyncMock(return_value=sfl_api.FarmBatchObservation(moment,payload,skipped,skipped)))
    single=AsyncMock()
    monkeypatch.setattr(sfl_api,"get_farm",single)
    save=AsyncMock(return_value=True)
    release=AsyncMock()
    monkeypatch.setattr(scaled_refresh,"save",save)
    monkeypatch.setattr(scaled_refresh,"release",release)
    monkeypatch.setattr(scaled_refresh,"_batch_paused_until",0)
    stats=dict(ok=0,missing=0,failed=0,deferred=0,batch_calls=0,batch_errors=0,batch_returned=0,batch_skipped=0,single_calls=0)
    await scaled_refresh.process(object(),work,s,stats)
    assert stats["ok"]==12 and stats["deferred"]==8 and s.target==12
    assert release.await_count==8 and all(c.kwargs["miss"] for c in release.await_args_list)
    single.assert_not_awaited()
