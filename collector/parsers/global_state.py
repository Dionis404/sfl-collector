"""
Общие для всех игроков данные, которые лежат внутри каждой фермы:
торговец в пещере (farm.cave.merchantVisit), задания недели
(farm.choreBoard.chores) и баунти-борд (farm.bounties.requests).

Берём не одну ферму, а консенсус по топу: так случайная ферма со старым
состоянием (давно не заходил) не подменит текущие данные.
"""
import json
from collections import Counter
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone

ANIMAL_BOUNTIES = {"Chicken", "Cow", "Sheep"}
MAX_TIMESTAMP_MS = 253402300799000  # 9999-12-31 23:59:59 UTC


def ms_to_dt(ms) -> datetime | None:
    if not ms:
        return None
    return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc)


def _key(obj) -> str:
    return json.dumps(obj, sort_keys=True, ensure_ascii=False)


def extract_calendar(farms: Iterable[dict]) -> tuple[list[dict], int, int] | None:
    """Расписание, число совпавших и число ферм с корректным calendar.dates."""
    schedules: Counter[tuple[str, ...]] = Counter()
    for farm in farms:
        calendar = farm.get("calendar")
        if not isinstance(calendar, dict):
            continue
        dates = calendar.get("dates")
        if not isinstance(dates, list) or not all(
            isinstance(event, dict)
            and isinstance(event.get("name"), str)
            and isinstance(event.get("date"), str)
            for event in dates
        ):
            continue
        schedules[tuple(sorted(_key(event) for event in dates))] += 1

    if not schedules:
        return None

    schedule, votes = schedules.most_common(1)[0]
    events = sorted((json.loads(event) for event in schedule), key=lambda event: event["date"])
    return events, votes, schedules.total()


def extract_weather_forecast(farms: Iterable[dict], now: datetime) -> tuple[list[dict], int, int] | None:
    """Консенсус прогнозов с текущими или будущими окнами."""
    forecasts = Counter()
    now_ms = int(now.timestamp() * 1000)
    for farm in farms:
        weather = farm.get("weather")
        forecast = weather.get("forecast") if isinstance(weather, dict) else None
        if not isinstance(forecast, list):
            continue
        windows = set()
        for event in forecast:
            if not isinstance(event, dict):
                continue
            name, start, end = event.get("name"), event.get("startAt"), event.get("endAt")
            if isinstance(name, str) and name and type(start) is int and type(end) is int:
                if 0 < start < end <= MAX_TIMESTAMP_MS and end > now_ms:
                    windows.add((start, end, name))
        if windows:
            forecasts[tuple(sorted(windows))] += 1

    if not forecasts:
        return None

    windows, votes = forecasts.most_common(1)[0]
    return [{"name": name, "startAt": start, "endAt": end} for start, end, name in windows], votes, forecasts.total()


def extract_floating_island(farms: Iterable[dict], now: datetime) -> dict | None:
    """Расписание Love Island и магазин текущего дня UTC."""
    midnight = now.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    day_start = int(midnight.timestamp() * 1000)
    tomorrow = int((midnight + timedelta(days=1)).timestamp() * 1000)
    schedules = Counter()
    shops = Counter()
    for farm in farms:
        island = farm.get("floatingIsland")
        if not isinstance(island, dict) or not isinstance(island.get("schedule"), list):
            continue
        windows = set()
        for window in island["schedule"]:
            if not isinstance(window, dict):
                continue
            start, end = window.get("startAt"), window.get("endAt")
            if type(start) is int and type(end) is int and 0 < start < end and end > day_start:
                windows.add((start, end))
        if not windows:
            continue
        schedules[tuple(sorted(windows))] += 1

        # У витрины нет своей даты. Окно текущего дня привязывает её к ротации.
        shop = island.get("shop")
        if isinstance(shop, dict) and any(day_start <= start < tomorrow for start, _ in windows):
            shops[_key(shop)] += 1

    if not schedules:
        return None

    windows, schedule_votes = schedules.most_common(1)[0]
    shop_key, shop_votes = shops.most_common(1)[0] if shops else (None, 0)
    shop = json.loads(shop_key) if shop_key is not None else None
    if shop is not None:
        # Игра добавляет постоянный товар из FLOATING_ISLAND_SHOP_ITEMS к ротации.
        shop.setdefault("Pet Egg", {
            "name": "Pet Egg", "type": "collectible", "cost": {"items": {"Love Charm": 10000}},
        })
    return {
        "schedule": [{"startAt": start, "endAt": end} for start, end in windows],
        "shop": shop,
        "schedule_votes": schedule_votes,
        "shop_votes": shop_votes,
        "farms_seen": schedules.total(),
    }


# --- Торговец ---

def _clean_offers(offers: list[dict]) -> list[dict]:
    return sorted(offers or [], key=lambda o: o.get("slot", 0))


def extract_merchant(farms: Iterable[dict]) -> dict | None:
    visits = []
    for farm in farms:
        visit = ((farm or {}).get("cave") or {}).get("merchantVisit")
        if visit and visit.get("offers") is not None:
            visits.append(visit)
    if not visits:
        return None

    # текущий визит — самый частый index среди ферм (у отставших может быть прошлый)
    index, _ = Counter(v.get("index") for v in visits).most_common(1)[0]
    same_visit = [v for v in visits if v.get("index") == index]

    offers_counter = Counter(_key(_clean_offers(v["offers"])) for v in same_visit)
    offers_key, offers_votes = offers_counter.most_common(1)[0]
    sample = same_visit[0]
    return {
        "visit_index": int(index),
        "opens_at": ms_to_dt(sample.get("opensAt")),
        "closes_at": ms_to_dt(sample.get("closesAt")),
        "next_opens_at": ms_to_dt(sample.get("nextOpensAt")),
        "offers": json.loads(offers_key),
        "generous_share": round(sum(1 for v in same_visit if v.get("generous")) / len(same_visit), 3),
        "offers_share": round(offers_votes / len(same_visit), 3),
        "farms_seen": len(same_visit),
    }


# --- Задания недели ---

def extract_chores(farms: Iterable[dict]) -> list[dict]:
    """[{npc, task, reward, started_at}] — консенсус набора заданий."""
    boards = []
    for farm in farms:
        chores = ((farm or {}).get("choreBoard") or {}).get("chores")
        if chores:
            # убираем личный прогресс игрока, оставляем только общее
            board = {
                npc: {"task": c.get("name"), "reward": c.get("reward"), "startedAt": c.get("startedAt")}
                for npc, c in chores.items()
            }
            boards.append(board)
    if not boards:
        return []

    def shape(board):  # набор заданий без времени старта
        return _key({npc: (c["task"], c["reward"]) for npc, c in board.items()})

    best_shape, _ = Counter(shape(b) for b in boards).most_common(1)[0]
    matching = [b for b in boards if shape(b) == best_shape]
    started = Counter(c["startedAt"] for b in matching for c in b.values() if c["startedAt"])
    started_at = ms_to_dt(started.most_common(1)[0][0]) if started else None

    sample = matching[0]
    return [
        {"npc": npc, "task": c["task"], "reward": c["reward"], "started_at": started_at}
        for npc, c in sorted(sample.items())
    ]


# --- Баунти-борд ---

def bounty_category(name: str) -> str:
    return "animal" if name in ANIMAL_BOUNTIES else "poppy"


def extract_bounties(farms: Iterable[dict]) -> list[dict]:
    boards = []
    for farm in farms:
        reqs = ((farm or {}).get("bounties") or {}).get("requests")
        if reqs:
            boards.append(reqs)
    if not boards:
        return []

    ids_key = lambda reqs: tuple(sorted(r.get("id") for r in reqs))  # noqa: E731
    best, _ = Counter(ids_key(b) for b in boards).most_common(1)[0]
    sample = next(b for b in boards if ids_key(b) == best)
    return [
        {
            "id": r["id"],
            "name": r.get("name"),
            "category": bounty_category(r.get("name", "")),
            "level": r.get("level"),
            "coins": r.get("coins"),
            "items": r.get("items"),
        }
        for r in sample
    ]
