"""
Интеграционный тест на настоящем Postgres: миграции + все задачи коллектора
с подменённым SFL API. Запускается только если задана переменная:

    COLLECTOR_TEST_DB="host:port:dbname:user:password" pytest -q

ВНИМАНИЕ: схема public указанной БД пересоздаётся — только для тестовой БД!
"""
import os
from datetime import datetime, timedelta, timezone

import asyncpg
import httpx
import pytest

from collector import config, db, migrate, sfl_api
from collector.jobs import item_checks, nightly_dump, tickets_leaderboard, top_farms
from tests.conftest import make_farm

DSN = os.environ.get("COLLECTOR_TEST_DB")
pytestmark = pytest.mark.skipif(not DSN, reason="COLLECTOR_TEST_DB не задан")

# Таблицы Аукциониста (Dionis404/auctioneer-bot, migrations) и farmers из goblin-bot — в урезанном виде
EXTERNAL_TABLES = """
CREATE TABLE auctions (
    auction_id text PRIMARY KEY, item_name text, item_type text, supply int, sfl_price numeric,
    ingredients jsonb, start_at timestamptz, end_at timestamptz, chapter_limit int, start_id int,
    raw jsonb, results_fetched boolean DEFAULT false, updated_at timestamptz DEFAULT now());
CREATE TABLE auction_results (
    auction_id text PRIMARY KEY REFERENCES auctions(auction_id), my_status text,
    participant_count int, supply int, leaderboard jsonb, fetched_at timestamptz DEFAULT now());
CREATE TABLE farmers (
    farm_id BIGINT PRIMARY KEY, tickets_tracked BOOLEAN NOT NULL DEFAULT false,
    tickets_excluded BOOLEAN NOT NULL DEFAULT false,
    game_username text, xp numeric, balance numeric, coins numeric,
    updated_at timestamptz DEFAULT now());
CREATE TABLE farm_cache (
    farm_id BIGINT PRIMARY KEY, data jsonb, tracked boolean DEFAULT false,
    first_seen timestamptz, last_requested_at timestamptz, updated_at timestamptz,
    is_refreshing boolean DEFAULT false);
"""

FARMS = {
    10: make_farm(wardrobe={"Pumpkin Hat": 1}),
    20: make_farm(wardrobe={"Pumpkin Hat": 2}),
    30: make_farm(),
}


@pytest.fixture
async def pool(monkeypatch):
    host, port, name, user, password = DSN.split(":")
    for k, v in dict(DB_HOST=host, DB_PORT=int(port), DB_NAME=name, DB_USER=user, DB_PASSWORD=password).items():
        monkeypatch.setattr(config, k, v)
    monkeypatch.setattr(config, "ITEM_CHECKS_TOP_N", 3)
    monkeypatch.setattr(config, "TOP_FARMS_N", 3)
    monkeypatch.setattr(config, "DUMP_TOP_N", 3)

    conn = await asyncpg.connect(host=host, port=int(port), database=name, user=user, password=password)
    await conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    assert await migrate.apply_migrations(conn) == sorted(p.name for p in migrate.MIGRATIONS_DIR.glob("*.sql"))
    assert await migrate.apply_migrations(conn) == []  # повторный запуск — ничего нового
    await conn.execute(EXTERNAL_TABLES)
    await conn.close()

    async def fake_get_farms(ids, **_):
        return {i: FARMS[i] for i in ids if i in FARMS}

    async def fake_leaderboard(farm_id, limit=None):
        top = [{"rank": i, "id": f"user{f}", "count": 1000 - i, "farmId": f,
                "experience": 2155 * i, "ascensionLevel": 0} for i, f in enumerate(FARMS, 1)]
        if limit:
            return {"topTen": top}
        return {"topTen": top[:1], "farmRankingDetails": [{"rank": 2500, "id": "far", "count": 5, "farmId": farm_id}]}

    monkeypatch.setattr(sfl_api, "get_farms", fake_get_farms)
    monkeypatch.setattr(sfl_api, "get_ticket_leaderboard", fake_leaderboard)

    p = await db.get_pool()
    yield p
    await db.close_pool()


async def test_auction_history_pagination(pool):
    from api.main import app

    await pool.execute(
        """INSERT INTO auctions (auction_id, item_name, start_at)
           SELECT 'auction-' || lpad(n::text, 3, '0'),
                  CASE WHEN n <= 102 THEN 'Pumpkin Hat' ELSE 'Other' END,
                  now() - interval '1 day'
           FROM generate_series(1, 103) AS auction(n)"""
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        params = {"history": "true", "limit": 100}
        first = await client.get("/api/auctions", params=params)
        second = await client.get("/api/auctions", params={**params, "offset": 100})
        assert first.status_code == second.status_code == 200
        assert [row["auction_id"] for row in first.json()] == [
            f"auction-{n:03d}" for n in range(1, 101)
        ]
        assert [row["auction_id"] for row in second.json()] == ["auction-101", "auction-102", "auction-103"]

        filtered = await client.get(
            "/api/auctions", params={**params, "offset": 100, "item_name": "pumpkin hat"}
        )
        assert filtered.status_code == 200
        assert [row["auction_id"] for row in filtered.json()] == ["auction-101", "auction-102"]
        end = await client.get("/api/auctions", params={**params, "offset": 103})
        assert end.status_code == 200 and end.json() == []
        invalid = await client.get("/api/auctions", params={**params, "offset": -1})
        assert invalid.status_code == 422


async def test_top_farms_saves_calendar_snapshot(pool, monkeypatch):
    event = {"name": "doubleDelivery", "date": "2026-12-24"}
    start = datetime.now(timezone.utc)
    forecast = [{
        "name": "flood", "startAt": int(start.timestamp() * 1000),
        "endAt": int((start + timedelta(days=1)).timestamp() * 1000),
    }]
    get_farms = sfl_api.get_farms

    async def get_farms_with_calendar(ids):
        farms = await get_farms(ids)
        return {
            farm_id: {**farm, "calendar": {"dates": [event]}, "weather": {"forecast": forecast}}
            if farm_id in (10, 20) else farm
            for farm_id, farm in farms.items()
        }

    monkeypatch.setattr(sfl_api, "get_farms", get_farms_with_calendar)
    await tickets_leaderboard.run()

    stats = await top_farms.run()

    assert stats["calendar_events"] == 1
    row = await pool.fetchrow("SELECT events, votes, farms_seen FROM calendar_event_snapshots")
    assert dict(row) == {"events": [event], "votes": 2, "farms_seen": 2}
    row = await pool.fetchrow("SELECT forecast, votes, farms_seen FROM weather_forecast_snapshots")
    assert dict(row) == {"forecast": forecast, "votes": 2, "farms_seen": 2}


async def test_top_farms_saves_current_faction_week_and_uses_configured_sources(pool, monkeypatch):
    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 23, 12, tzinfo=timezone.utc)

    week = "2026-12-21"
    kitchen = [{"item": "Radish", "amount": 8}]
    pet = [{"food": "Popcorn", "quantity": 6}]
    progress = {"totalXP": 123.5, "goalXP": 200, "goalReached": False}
    faction = {
        "kitchen": {"week": week, "requests": kitchen},
        "pet": {"week": week, "requests": pet},
        "history": {week: {"collectivePet": progress}},
    }
    calls = []

    async def get_farms(ids):
        calls.append(ids)
        if ids == [555]:
            return {555: {"faction": {**faction, "name": "nightshades"}}}
        return {farm_id: {**FARMS[farm_id], "faction": {**faction, "name": "goblins"}} for farm_id in ids}

    monkeypatch.setattr(top_farms, "datetime", FixedClock)
    monkeypatch.setattr(config, "FACTION_SOURCE_FARM_IDS", [555, 10])
    monkeypatch.setattr(sfl_api, "get_farms", get_farms)
    await tickets_leaderboard.run()

    stats = await top_farms.run()

    assert calls == [[10, 20, 30], [555]]
    assert stats["faction_snapshots"] == 2
    rows = await pool.fetch(
        """SELECT week_start, faction, kitchen_requests, pet_requests, collective_pet, farms_seen
           FROM faction_week_snapshots ORDER BY faction"""
    )
    assert [row["faction"] for row in rows] == ["goblins", "nightshades"]
    assert [row["farms_seen"] for row in rows] == [3, 1]
    for row in rows:
        assert row["week_start"].isoformat() == week
        assert row["kitchen_requests"] == kitchen
        assert row["pet_requests"] == pet
        assert row["collective_pet"] == progress


async def test_top_farms_saves_floating_island_snapshot(pool, monkeypatch):
    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 23, 18, tzinfo=timezone.utc)

    schedule = [{"startAt": 1798039200000, "endAt": 1798041000000}]
    item = {"name": "Flower Coin", "type": "collectible", "cost": {"items": {"Love Charm": 1500}}}

    async def get_farms(ids):
        return {
            farm_id: {**FARMS[farm_id], "floatingIsland": {"schedule": schedule, "shop": {"Flower Coin": item}}}
            for farm_id in ids
        }

    monkeypatch.setattr(top_farms, "datetime", FixedClock)
    monkeypatch.setattr(sfl_api, "get_farms", get_farms)
    await tickets_leaderboard.run()

    stats = await top_farms.run()

    assert stats["floating_island_windows"] == 1
    row = await pool.fetchrow("SELECT * FROM floating_island_snapshots")
    assert row["taken_at"] == FixedClock.now()
    assert row["schedule"] == schedule
    assert row["shop"]["Flower Coin"] == item
    assert row["schedule_votes"] == row["shop_votes"] == row["farms_seen"] == 3


async def test_full_flow(pool, monkeypatch):
    # --- лидерборд + отслеживаемый фермер вне топа ---
    await pool.execute("INSERT INTO farmers (farm_id, tickets_tracked) VALUES (555, true)")
    stats = await tickets_leaderboard.run()
    assert stats["top"] == 3 and stats["excluded"] == 1
    assert await pool.fetchval("SELECT count(*) FROM top500_snapshots") == 3
    assert await pool.fetchval("SELECT tickets_excluded FROM farmers WHERE farm_id = 555") is True

    # --- быстрый цикл по топу ---
    stats = await top_farms.run()
    assert stats == {"farms": 3, "merchant_visit": -2, "merchant_source": "top",
                     "chores": 2, "bounties": 3, "ticket_npcs": 1}
    merchant = await pool.fetchrow("SELECT * FROM cave_merchant_visits")
    assert merchant["visit_index"] == -2 and len(merchant["offers"]) == 2
    assert await pool.fetchval("SELECT count(*) FROM weekly_chores") == 2
    assert await pool.fetchval("SELECT category FROM bounty_requests WHERE id = 'ab12cd'") == "poppy"
    tywin = await pool.fetchrow("SELECT * FROM ticket_delivery_consensus WHERE npc = 'tywin'")
    assert tywin["items"] == {"Gold": 3.0} and tywin["votes"] == 3
    # повторный цикл не дублирует торговца/задания/баунти
    await top_farms.run()
    assert await pool.fetchval("SELECT count(*) FROM cave_merchant_visits") == 1
    assert await pool.fetchval("SELECT count(*) FROM bounty_requests") == 3
    assert await pool.fetchval("SELECT count(*) FROM collector_runs WHERE status = 'ok'") == 3

    # --- аукцион закончился 2 часа назад ---
    end = datetime.now(timezone.utc) - timedelta(hours=2)
    await pool.execute(
        "INSERT INTO auctions (auction_id, item_name, item_type, supply, end_at) VALUES ('auc1','Pumpkin Hat','wearable',2,$1)",
        end,
    )
    await pool.execute(
        "INSERT INTO auction_results (auction_id, supply, leaderboard) VALUES ('auc1', 2, $1)",
        [{"rank": 1, "farmId": 10}, {"rank": 2, "farmId": 99}, {"rank": 3, "farmId": 20}],
    )
    stats = await item_checks.run_pass()
    assert stats["auction"] == 2 and stats["errors"] == 0  # auction_end + plus_1h, plus_24h ещё рано

    checks = {r["trigger"]: r for r in await pool.fetch("SELECT * FROM item_checks")}
    assert set(checks) == {"auction_end", "auction_plus_1h"}
    winners = await pool.fetch("SELECT farm_id FROM item_check_owners WHERE check_id = $1", checks["auction_end"]["id"])
    assert [r["farm_id"] for r in winners] == [10]  # 99 вне топа, 20 — за пределами supply
    holders = await pool.fetch(
        "SELECT farm_id, amount FROM item_check_owners WHERE check_id = $1 ORDER BY farm_id",
        checks["auction_plus_1h"]["id"],
    )
    assert [(r["farm_id"], float(r["amount"])) for r in holders] == [(10, 1.0), (20, 2.0)]

    # повторный проход ничего не дублирует
    assert (await item_checks.run_pass())["auction"] == 0

    # --- ручная проверка из админки ---
    req_id = await pool.fetchval(
        "INSERT INTO item_check_requests (item_name, item_type, top_n) VALUES ('Pumpkin Hat','wearable',3) RETURNING id"
    )
    assert (await item_checks.run_pass())["manual"] == 1
    req = await pool.fetchrow("SELECT * FROM item_check_requests WHERE id = $1", req_id)
    assert req["status"] == "done" and req["check_id"] is not None
    # кулдаун: вторая ручная проверка ждёт
    await pool.execute("INSERT INTO item_check_requests (item_name, item_type) VALUES ('X','wearable')")
    assert (await item_checks.run_pass())["manual"] == 0

    # --- ночной дамп ---
    async def fake_manifest():
        return [{"filename": "2026-10-27/active.jsonl.gz", "modifiedAt": "2026-10-27T22:00:59.000Z"}]

    async def fake_stream(_filename):
        for fid, farm in FARMS.items():
            yield {"id": fid, "farm": farm, "isBlacklisted": False}
        yield {"id": 777, "farm": make_farm(), "isBlacklisted": True}

    monkeypatch.setattr(sfl_api, "get_dump_manifest", fake_manifest)
    monkeypatch.setattr(sfl_api, "stream_dump", fake_stream)
    # фермер сообщества, чья ферма есть в дампе: статы обновятся из дампа,
    # а farm_cache сидируется полным объектом фермы
    await pool.execute("INSERT INTO farmers (farm_id) VALUES (10)")
    stats = await nightly_dump.run()
    assert stats["farms"] == 4 and stats["top_farms_found"] == 3 and stats["item_checks"] == 1
    tango = await pool.fetchrow("SELECT * FROM delivery_stats_daily WHERE npc = 'tango'")
    assert tango["orders"] == 3 and tango["reward_type"] == "coins"  # забаненная ферма не учтена
    assert (await nightly_dump.run())["skipped"] == "already_processed"

    # фермер сообщества обновлён из дампа (без ежедневного getFarms)
    assert stats["farmers_updated"] == 1
    farmer = await pool.fetchrow("SELECT * FROM farmers WHERE farm_id = 10")
    assert farmer["updated_at"] is not None
    cache_row = await pool.fetchrow("SELECT data, tracked FROM farm_cache WHERE farm_id = 10")
    assert cache_row["tracked"] is True and cache_row["data"] is not None
    # статы всех ферм дампа лежат в farm_stats_daily
    assert await pool.fetchval("SELECT count(*) FROM farm_stats_daily WHERE dump_date = '2026-10-27'") == 4


async def test_merchant_from_source_farms_when_top_has_no_cave(pool, monkeypatch):
    """У топа лидерборда пещеры нет — торговец берётся с MERCHANT_SOURCE_FARM_IDS."""
    no_cave = {fid: {k: v for k, v in make_farm().items() if k != "cave"} for fid in (10, 20, 30)}
    source = {62559: make_farm(merchant_index=-5)}
    requested = []

    async def fake_get_farms(ids, **_):
        requested.append(list(ids))
        return {i: (no_cave.get(i) or source.get(i)) for i in ids if i in no_cave or i in source}

    monkeypatch.setattr(sfl_api, "get_farms", fake_get_farms)
    monkeypatch.setattr(config, "MERCHANT_SOURCE_FARM_IDS", [62559])
    await tickets_leaderboard.run()
    stats = await top_farms.run()
    assert stats["merchant_visit"] == -5 and stats["merchant_source"] == "source_farms"
    assert requested[-1] == [62559]
    assert await pool.fetchval("SELECT visit_index FROM cave_merchant_visits") == -5


async def test_chapter16_dump_history_and_api(pool, monkeypatch):
    """Глава 16: мутанты/магазин по дампу, профили топа с Grinx's Hammer, история баунти, API."""
    import httpx

    from api.main import app
    from collector import game_data

    b1 = game_data.ascension_baseline(1)
    await tickets_leaderboard.run()
    latest = {r["farm_id"]: r for r in await pool.fetch("SELECT * FROM top_player_latest")}
    assert latest[10]["level"] == 7 and latest[10]["total_level"] == 7      # 2155 опыта = 7 уровень

    # --- история баунти: два цикла с одним бордом, потом борд меняется ---
    await top_farms.run()
    await top_farms.run()
    boards = await pool.fetch("SELECT * FROM bounty_board_snapshots ORDER BY id")
    assert len(boards) == 1 and boards[0]["last_seen"] > boards[0]["first_seen"]
    new_board = {fid: make_farm(bounty_ids=("zz9999",)) for fid in FARMS}
    async def farms_new_board(ids, **_):
        return {i: new_board[i] for i in ids if i in new_board}
    monkeypatch.setattr(sfl_api, "get_farms", farms_new_board)
    await top_farms.run()
    assert await pool.fetchval("SELECT count(*) FROM bounty_board_snapshots") == 2

    # --- дамп, снятый в главе 16 ---
    dump_farms = {
        10: {**make_farm(wardrobe={"Duende Hat": 1}, inventory={"Grinx's Hammer": 1, "Mushroom Chicken": 2}),
             "bumpkin": {"experience": b1}, "island": {"ascensionLevel": 1}},
        20: {**make_farm(inventory={"Mushroom Chicken": 1}), "bumpkin": {"experience": 2155}},
        30: make_farm(),
        555: make_farm(inventory={"Mushroom Chicken": 5}),            # не в топе
        777: make_farm(inventory={"Mushroom Chicken": 9}),            # забанен — не считается
    }

    async def manifest():
        return [{"filename": "2026-11-05/active.jsonl.gz", "modifiedAt": "2026-11-05T22:00:59.000Z"}]

    async def stream(_):
        for fid, farm in dump_farms.items():
            yield {"id": fid, "farm": farm, "isBlacklisted": fid == 777}

    monkeypatch.setattr(sfl_api, "get_dump_manifest", manifest)
    monkeypatch.setattr(sfl_api, "stream_dump", stream)
    stats = await nightly_dump.run()
    assert stats["chapter"] == "Cave Dwellers" and stats["watched"] == ["Grinx's Hammer"]
    assert stats["top_profiles"] == 3

    chick = await pool.fetchrow("SELECT * FROM chapter_item_stats_daily WHERE item = 'Mushroom Chicken'")
    assert (chick["holders"], float(chick["total"]), chick["top_holders"], float(chick["top_total"])) == (3, 8, 2, 3)
    prof = await pool.fetchrow("SELECT * FROM top_player_profiles WHERE farm_id = 10")
    assert (prof["ascension"], prof["level"], prof["total_level"]) == (1, 1, 151)
    assert prof["watched_items"] == {"Grinx's Hammer": 1.0}

    # --- API ---
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        ch = (await c.get("/sfl/chapter/items")).json()
        assert ch["chapter"] == "Cave Dwellers" and ch["date"] == "2026-11-05"
        mut = (await c.get("/sfl/chapter/items", params={"source": "mutant"})).json()["rows"]
        assert {r["source"] for r in mut} == {"mutant"} and len(mut) == 7

        grinx = (await c.get("/sfl/top/watched/Grinx's Hammer")).json()
        assert grinx["farms_checked"] == 3 and [o["farm_id"] for o in grinx["owners"]] == [10]
        assert (await c.get("/sfl/top/watched/Nothing")).status_code == 404

        profiles = (await c.get("/sfl/top/profiles")).json()
        assert profiles["date"] == "2026-11-05" and len(profiles["rows"]) == 3
        assert len((await c.get("/sfl/top/latest", params={"limit": 2})).json()) == 2

        boards = (await c.get("/sfl/bounties/history")).json()
        assert [len(b["requests"]) for b in boards] == [1, 3]          # новый борд сверху
        assert (await c.get("/sfl/bounties/history", params={"category": "poppy"})).json()[1]["requests"][0]["id"] == "ab12cd"

        chores = (await c.get("/sfl/chores/history")).json()
        assert len(chores) == 1 and {t["npc"] for t in chores[0]["tasks"]} == {"peggy", "miranda"}

        hist = (await c.get("/sfl/deliveries/tickets/history", params={"npc": "tywin"})).json()
        assert len(hist) == 1 and hist[0]["items"] == {"Gold": 3.0}   # 3 одинаковых снимка склеены в 1

        cur = (await c.get("/sfl/chapter/current")).json()
        assert cur["number"] in (15, 16) and cur["items"]


async def test_scaled_queue_300_farms_lease_priority_and_partial_batches(pool,monkeypatch):
    from collector.jobs import scaled_refresh
    from collector.sfl_api import FarmBatchObservation
    monkeypatch.setattr(scaled_refresh,"_sizer",scaled_refresh.BatchSizer(20,40))
    monkeypatch.setattr(scaled_refresh,"_batch_paused_until",0.0)
    await pool.execute("""
        INSERT INTO farm_refresh_queue(farm_id,priority,created_at)
        SELECT n, CASE WHEN n>240 THEN 2 ELSE 0 END, now()-interval '30 seconds'
        FROM generate_series(1,300) AS n
    """)
    calls=[]
    async def observe(ids):
        calls.append(ids)
        returned=ids[:20]  # synthetic 5.5MB cap equivalent
        observed=datetime.now(timezone.utc)
        data={fid:{"id":fid,"farm":{"inventory":{"Wood":fid}},
                   "_collector":{"source":"community_batch","observedAt":observed.isoformat()}} for fid in returned}
        rest=frozenset(ids[20:])
        return FarmBatchObservation(observed,data,rest,rest)
    async def single(fid):
        calls.append([fid])
        return {"id":fid,"farm":{"inventory":{"Wood":fid}},"updatedAt":1}
    monkeypatch.setattr(sfl_api,"observe_farms_batch",observe)
    monkeypatch.setattr(sfl_api,"get_farm",single)
    # First lease should contain high priority IDs only.
    leased=await scaled_refresh.claim(pool,20)
    assert len(leased)==20 and all(c.farm_id>240 for c in leased)
    second=await scaled_refresh.claim(pool,20)
    assert not {c.farm_id for c in leased}&{c.farm_id for c in second}
    # Crash/restart: simulate an expired lease. All claims remain durable.
    await pool.execute("UPDATE farm_refresh_queue SET lease_until=now()-interval '1 second'")
    for _ in range(40):
        result=await scaled_refresh.run()
        # Advance only synthetic queue delays instead of sleeping. Real
        # limiter is NOT called in this test, so no SFL load.
        if not result.get("queue_left",1):
            break
        await pool.execute("UPDATE farm_refresh_queue SET requested_at=now()-interval '1 second',created_at=LEAST(created_at,now()-interval '30 seconds')")
    assert await pool.fetchval("SELECT count(*) FROM farm_refresh_queue")==0
    assert await pool.fetchval("SELECT count(*) FROM farm_cache")==300
    assert all(x>240 for x in calls[0])
    assert len(calls)<=19, f"{len(calls)} calls"
    assert await pool.fetchval("SELECT count(*) FROM farm_cache WHERE data->'_collector'->>'source'='community_batch'")>=295


async def test_shared_api_budget_persisted_status_metrics_on_test_db(pool):
    from collector.shared_api_budget import budget
    # First request is safe on isolated DB; no actual network call.
    async with budget(pool,"collector","farm_batch",interval=10) as meter:
        meter.result(429,"42")
    wait=await pool.fetchval("SELECT EXTRACT(EPOCH FROM next_at-clock_timestamp()) FROM sfl_api_budget WHERE scope='community'")
    assert float(wait)>39
    r=await pool.fetchrow("SELECT service,operation,status,requests FROM sfl_api_usage_minute")
    assert tuple(r.values())==("collector","farm_batch",429,1)
    from api.main import app
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test") as client:
        response=await client.get("/sfl/api-usage?hours=1")
        assert response.status_code==200
        assert response.json()[0]["requests"]==1
        assert response.json()[0]["status"]==429


async def test_shared_budget_priorities_across_connections(pool,monkeypatch):
    import asyncio
    from collector import shared_api_budget as gate
    monkeypatch.setattr(gate,"MIN_INTERVAL",.01)
    order=[]
    async def request(name,priority):
        async with gate.budget(pool,"collector",name,interval=.01,priority=priority) as meter:
            order.append(name);meter.result(200)
    async with pool.acquire() as blocker:
        await blocker.execute("SELECT pg_advisory_lock($1)",gate.LOCK)
        jobs=[asyncio.create_task(request("other",0)),asyncio.create_task(request("marketplaceActivity",1)),asyncio.create_task(request("farm_batch",2))]
        for _ in range(50):
            if await blocker.fetchval("SELECT count(*) FROM sfl_api_waiter")==3:break
            await asyncio.sleep(.02)
        assert await blocker.fetchval("SELECT count(*) FROM sfl_api_waiter")==3
        await blocker.execute("SELECT pg_advisory_unlock($1)",gate.LOCK)
        await asyncio.gather(*jobs)
    assert order==["farm_batch","marketplaceActivity","other"]
