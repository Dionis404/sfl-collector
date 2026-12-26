"""Общие данные фракции из состояния ферм."""

from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta
from math import isfinite

FACTION_NAMES = frozenset({"bumpkins", "goblins", "nightshades", "sunflorians"})


@dataclass
class FactionSnapshot:
    faction: str
    kitchen_requests: list[dict] | None
    pet_requests: list[dict] | None
    collective_pet: dict | None
    previous_collective_pet: dict | None
    farms_seen: int


def _requests(board: object, week: str, item_key: str, amount_key: str) -> tuple | None:
    if not isinstance(board, dict) or board.get("week") != week:
        return None
    requests = board.get("requests")
    if not isinstance(requests, list):
        return None

    result = []
    for request in requests:
        if not isinstance(request, dict):
            return None
        item = request.get(item_key)
        amount = request.get(amount_key)
        if not isinstance(item, str) or not item or type(amount) is not int or amount <= 0:
            return None
        result.append((item, amount))
    return tuple(result)


def _collective_pet(faction: dict, week: str) -> dict | None:
    history = faction.get("history")
    entry = history.get(week) if isinstance(history, dict) else None
    pet = entry.get("collectivePet") if isinstance(entry, dict) else None
    if not isinstance(pet, dict):
        return None
    for key in ("totalXP", "goalXP"):
        xp = pet.get(key)
        if type(xp) not in (int, float) or not isfinite(xp) or xp < 0:
            return None
    return {key: pet[key] for key in ("totalXP", "goalXP", "goalReached", "streak", "sleeping") if key in pet}


def _most_common_requests(samples: Iterable[tuple | None], item_key: str, amount_key: str) -> list[dict] | None:
    counts = Counter(sample for sample in samples if sample is not None)
    if not counts:
        return None
    requests, _ = counts.most_common(1)[0]
    return [{item_key: item, amount_key: amount} for item, amount in requests]


def extract_faction_snapshots(farms: Iterable[dict], week_start: date) -> list[FactionSnapshot]:
    week = week_start.isoformat()
    previous_week = (week_start - timedelta(weeks=1)).isoformat()
    by_faction = defaultdict(list)
    for farm in farms:
        faction = farm.get("faction")
        if not isinstance(faction, dict):
            continue
        name = faction.get("name")
        if not isinstance(name, str) or name not in FACTION_NAMES:
            continue
        kitchen = _requests(faction.get("kitchen"), week, "item", "amount")
        pet = _requests(faction.get("pet"), week, "food", "quantity")
        progress = _collective_pet(faction, week)
        previous_progress = _collective_pet(faction, previous_week)
        if any(value is not None for value in (kitchen, pet, progress, previous_progress)):
            by_faction[name].append((kitchen, pet, progress, previous_progress))

    snapshots = []
    for name, samples in sorted(by_faction.items()):
        # totalXP — общий накопительный счёт фракции. Фермы могут отставать.
        progress = max(
            (sample[2] for sample in samples if sample[2] is not None),
            key=lambda pet: pet["totalXP"],
            default=None,
        )
        previous_progress = max(
            (sample[3] for sample in samples if sample[3] is not None),
            key=lambda pet: pet["totalXP"],
            default=None,
        )
        snapshots.append(FactionSnapshot(
            faction=name,
            kitchen_requests=_most_common_requests((sample[0] for sample in samples), "item", "amount"),
            pet_requests=_most_common_requests((sample[1] for sample in samples), "food", "quantity"),
            collective_pet=progress,
            previous_collective_pet=previous_progress,
            farms_seen=len(samples),
        ))
    return snapshots
