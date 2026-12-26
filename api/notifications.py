"""Данные для уведомлений бота о календаре, Love Island и бонусах фракций."""

from datetime import datetime, time, timedelta, timezone

from fastapi import APIRouter, HTTPException

from collector import db

router = APIRouter(prefix="/sfl")
MAX_XP_BOOST_STREAK = 8


@router.get("/calendar/current")
async def calendar_current():
    """События с начала сегодняшнего дня UTC и позже из последнего снимка."""
    pool = await db.get_pool()
    snapshot = await pool.fetchrow(
        "SELECT taken_at, events FROM calendar_event_snapshots ORDER BY taken_at DESC LIMIT 1"
    )
    if snapshot is None:
        raise HTTPException(404, "Данных календаря пока нет")

    today = datetime.now(timezone.utc).date()
    events = []
    for event in snapshot["events"]:
        try:
            starts_at = datetime.fromisoformat(event["date"])
        except ValueError:
            continue
        if starts_at.tzinfo is None:
            starts_at = starts_at.replace(tzinfo=timezone.utc)
        starts_at = starts_at.astimezone(timezone.utc)
        if starts_at.date() >= today:
            event_id = f"calendar:{starts_at.isoformat()}:{event['name']}:{event.get('title', '')}"
            events.append({**event, "id": event_id, "starts_at": starts_at})
    return {"taken_at": snapshot["taken_at"], "events": sorted(events, key=lambda event: event["starts_at"])}


@router.get("/love-island/current")
async def love_island_current():
    """Текущие и ближайшие открытия и витрина текущего дня UTC."""
    now = datetime.now(timezone.utc)
    midnight = datetime.combine(now.date(), time.min, timezone.utc)
    pool = await db.get_pool()
    snapshot = await pool.fetchrow(
        """
        SELECT latest.taken_at, latest.schedule, rotation.taken_at AS shop_taken_at, rotation.shop
        FROM (
            SELECT taken_at, schedule FROM floating_island_snapshots ORDER BY taken_at DESC LIMIT 1
        ) latest
        LEFT JOIN LATERAL (
            SELECT taken_at, shop FROM floating_island_snapshots
            WHERE taken_at >= $1 AND taken_at < $2 AND shop IS NOT NULL
            ORDER BY taken_at DESC LIMIT 1
        ) rotation ON true
        """,
        midnight, midnight + timedelta(days=1),
    )
    if snapshot is None:
        raise HTTPException(404, "Данных Love Island пока нет")

    windows = [
        {
            "id": f"love-island:opening:{window['startAt']}",
            "opens_at": datetime.fromtimestamp(window["startAt"] / 1000, tz=timezone.utc),
            "closes_at": datetime.fromtimestamp(window["endAt"] / 1000, tz=timezone.utc),
        }
        for window in snapshot["schedule"]
        if window["endAt"] > now.timestamp() * 1000
    ]
    shop = None
    if snapshot["shop"] is not None:
        shop = {
            "id": f"love-island:shop:{now.date().isoformat()}",
            "date": now.date(),
            "taken_at": snapshot["shop_taken_at"],
            "items": list(snapshot["shop"].values()),
        }
    return {"taken_at": snapshot["taken_at"], "windows": windows, "shop": shop}


@router.get("/factions/pet-boosts")
async def faction_pet_boosts():
    """Бонус +50% XP на уровне фракции для текущей и следующей недели."""
    now = datetime.now(timezone.utc)
    week_start = now.date() - timedelta(days=now.weekday())
    pool = await db.get_pool()
    snapshots = await pool.fetch(
        """
        WITH candidates AS (
            SELECT faction, week_start + 7 AS boost_week, taken_at,
                   collective_pet AS pet, false AS finalized
            FROM faction_week_snapshots WHERE week_start IN ($1, $2) AND collective_pet IS NOT NULL
            UNION ALL
            SELECT faction, week_start AS boost_week, taken_at, previous_collective_pet, true
            FROM faction_week_snapshots WHERE week_start = $1 AND previous_collective_pet IS NOT NULL
        )
        SELECT DISTINCT ON (boost_week, faction) faction, boost_week, taken_at, pet, finalized
        FROM candidates ORDER BY boost_week, faction, finalized DESC, taken_at DESC
        """,
        week_start, week_start - timedelta(weeks=1),
    )
    boosts = []
    for row in snapshots:
        pet = row["pet"]
        streak = pet.get("streak")
        if type(streak) is not int or streak < MAX_XP_BOOST_STREAK:
            continue
        if not row["finalized"] and pet.get("goalReached") is not True:
            continue
        starts_at = datetime.combine(row["boost_week"], time.min, timezone.utc)
        boosts.append({
            "id": f"faction-pet-xp50:{row['faction']}:{row['boost_week']}",
            "faction": row["faction"],
            "streak": streak,
            "milestone": streak == MAX_XP_BOOST_STREAK,
            "xp_bonus_percent": 50,
            "state": "active" if starts_at <= now else "scheduled",
            "starts_at": starts_at,
            "ends_at": starts_at + timedelta(weeks=1),
            "taken_at": row["taken_at"],
        })
    return {"week_start": week_start, "boosts": boosts}
