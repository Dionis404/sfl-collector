"""
Быстрый цикл: топ-N ферм лидерборда одним массовым запросом (getFarms),
из них — торговец в пещере, задания недели, баунти-борд, календарь
событий, Love Island, данные фракций и консенсус по билетным доставкам.

Почему топ лидерборда: эти игроки заходят каждый день, у них актуальное
состояние. 100 ферм = 1–4 запроса (лимит ответа 5.5 МБ, остаток дозапрашиваем).
"""
import asyncio
import logging
from datetime import datetime, timedelta, timezone

import asyncpg
import httpx

from collector import config, db, sfl_api
from collector.parsers import deliveries, factions, global_state
from collector.runs import latest_top, tracked_run

log = logging.getLogger(__name__)


async def save_merchant(con: asyncpg.Connection, m: dict, now: datetime) -> None:
    await con.execute(
        """
        INSERT INTO cave_merchant_visits
            (visit_index, opens_at, closes_at, next_opens_at, offers,
             generous_share, offers_share, farms_seen, first_seen, last_seen)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9)
        ON CONFLICT (visit_index) DO UPDATE SET
            opens_at = EXCLUDED.opens_at, closes_at = EXCLUDED.closes_at,
            next_opens_at = EXCLUDED.next_opens_at, offers = EXCLUDED.offers,
            generous_share = EXCLUDED.generous_share, offers_share = EXCLUDED.offers_share,
            farms_seen = EXCLUDED.farms_seen, last_seen = EXCLUDED.last_seen
        """,
        m["visit_index"], m["opens_at"], m["closes_at"], m["next_opens_at"], m["offers"],
        m["generous_share"], m["offers_share"], m["farms_seen"], now,
    )


async def save_chores(con: asyncpg.Connection, chores: list[dict], now: datetime) -> None:
    await con.executemany(
        """
        INSERT INTO weekly_chores (started_at, npc, task, reward, first_seen, last_seen)
        VALUES ($1,$2,$3,$4,$5,$5)
        ON CONFLICT (started_at, npc) DO UPDATE SET
            task = EXCLUDED.task, reward = EXCLUDED.reward, last_seen = EXCLUDED.last_seen
        """,
        [(c["started_at"], c["npc"], c["task"], c["reward"], now) for c in chores if c["started_at"]],
    )


async def save_bounties(con: asyncpg.Connection, bounties: list[dict], now: datetime) -> None:
    await con.executemany(
        """
        INSERT INTO bounty_requests (id, name, category, level, coins, items, first_seen, last_seen)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$7)
        ON CONFLICT (id) DO UPDATE SET
            name = EXCLUDED.name, category = EXCLUDED.category, level = EXCLUDED.level,
            coins = EXCLUDED.coins, items = EXCLUDED.items, last_seen = EXCLUDED.last_seen
        """,
        [(b["id"], b["name"], b["category"], b["level"], b["coins"], b["items"], now) for b in bounties],
    )


async def save_bounty_board(con: asyncpg.Connection, bounties: list[dict], now: datetime) -> None:
    """Новая запись состава борда — только если набор запросов изменился."""
    ids = sorted(b["id"] for b in bounties)
    last = await con.fetchrow("SELECT id, request_ids FROM bounty_board_snapshots ORDER BY first_seen DESC, id DESC LIMIT 1")
    if last and list(last["request_ids"]) == ids:
        await con.execute("UPDATE bounty_board_snapshots SET last_seen = $2 WHERE id = $1", last["id"], now)
    else:
        await con.execute(
            "INSERT INTO bounty_board_snapshots (request_ids, first_seen, last_seen) VALUES ($1, $2, $2)", ids, now
        )


async def save_ticket_consensus(con: asyncpg.Connection, rows: list, now: datetime) -> None:
    await con.executemany(
        """
        INSERT INTO ticket_delivery_consensus
            (taken_at, npc, items, base_tickets, votes, total, share, variants)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
        """,
        [(now, r.npc, r.items, r.base_tickets, r.votes, r.total, r.share, r.variants) for r in rows],
    )


async def run() -> dict:
    pool = await db.get_pool()
    async with tracked_run(pool, "top_farms") as stats:
        top = await latest_top(pool, config.TOP_FARMS_N)
        if not top:
            log.warning("Нет снимка top500_snapshots — пропускаю цикл по топу")
            stats["farms"] = 0
            return stats

        farms = await sfl_api.get_farms([r["farm_id"] for r in top])
        farm_list = list(farms.values())
        stats["farms"] = len(farm_list)

        merchant = global_state.extract_merchant(farm_list)
        merchant_source = "top"
        if merchant is None and config.MERCHANT_SOURCE_FARM_IDS:
            # у топа пещеры нет — берём торговца с ферм, где она точно есть
            extra = await sfl_api.get_farms(config.MERCHANT_SOURCE_FARM_IDS)
            merchant = global_state.extract_merchant(list(extra.values()))
            merchant_source = "source_farms"
        chores = global_state.extract_chores(farm_list)
        bounties = global_state.extract_bounties(farm_list)
        consensus = deliveries.ticket_consensus(farm_list)
        calendar = global_state.extract_calendar(farm_list)

        # все строки одного запуска получают одинаковый last_seen —
        # «текущие» данные = строки с максимальным last_seen
        now = datetime.now(timezone.utc)
        weather = global_state.extract_weather_forecast(farm_list, now)
        floating_island = global_state.extract_floating_island(farm_list, now)
        week_start = now.date() - timedelta(days=now.weekday())
        faction_snapshots = factions.extract_faction_snapshots(farm_list, week_start)
        complete_factions = {
            row.faction for row in faction_snapshots
            if row.kitchen_requests is not None and row.pet_requests is not None and row.collective_pet is not None
        }
        source_ids = sorted(set(config.FACTION_SOURCE_FARM_IDS) - farms.keys())
        if source_ids and complete_factions != factions.FACTION_NAMES:
            try:
                source_farms = await sfl_api.get_farms(source_ids)
            except httpx.HTTPError:
                log.exception("Не удалось получить резервные фермы для сбора данных фракций")
            else:
                faction_snapshots = factions.extract_faction_snapshots(
                    (farms | source_farms).values(), week_start,
                )

        async with pool.acquire() as con, con.transaction():
            if merchant:
                await save_merchant(con, merchant, now)
            if chores:
                await save_chores(con, chores, now)
            if bounties:
                await save_bounties(con, bounties, now)
                await save_bounty_board(con, bounties, now)
            if consensus:
                await save_ticket_consensus(con, consensus, now)
            if calendar is not None:
                events, votes, farms_seen = calendar
                await con.execute(
                    """INSERT INTO calendar_event_snapshots (taken_at, events, votes, farms_seen)
                       VALUES ($1, $2, $3, $4)""",
                    now, events, votes, farms_seen,
                )
                stats.update(calendar_events=len(events), calendar_votes=votes, calendar_farms=farms_seen)
            if weather is not None:
                forecast, votes, farms_seen = weather
                await con.execute(
                    """INSERT INTO weather_forecast_snapshots (taken_at, forecast, votes, farms_seen)
                       VALUES ($1, $2, $3, $4)""",
                    now, forecast, votes, farms_seen,
                )
                stats.update(weather_forecast_events=len(forecast), weather_forecast_votes=votes)
            if floating_island is not None:
                await con.execute(
                    """INSERT INTO floating_island_snapshots
                           (taken_at, schedule, shop, schedule_votes, shop_votes, farms_seen)
                       VALUES ($1, $2, $3, $4, $5, $6)""",
                    now, floating_island["schedule"], floating_island["shop"], floating_island["schedule_votes"],
                    floating_island["shop_votes"], floating_island["farms_seen"],
                )
                stats["floating_island_windows"] = len(floating_island["schedule"])
            if faction_snapshots:
                await con.executemany(
                    """INSERT INTO faction_week_snapshots
                           (week_start, faction, taken_at, kitchen_requests, pet_requests,
                            collective_pet, previous_collective_pet, farms_seen)
                       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)""",
                    [
                        (week_start, row.faction, now, row.kitchen_requests, row.pet_requests,
                         row.collective_pet, row.previous_collective_pet, row.farms_seen)
                        for row in faction_snapshots
                    ],
                )
                stats["faction_snapshots"] = len(faction_snapshots)

        stats.update(
            merchant_visit=merchant["visit_index"] if merchant else None,
            merchant_source=merchant_source if merchant else None,
            chores=len(chores),
            bounties=len(bounties),
            ticket_npcs=len(consensus),
        )
        log.info("Цикл по топу: %s", stats)
        return stats


if __name__ == "__main__":
    async def _main():
        logging.basicConfig(level=logging.INFO)
        try:
            await run()
        finally:
            await sfl_api.close()
            await db.close_pool()

    asyncio.run(_main())
