from datetime import date

from collector.parsers.factions import extract_faction_snapshots


def test_faction_requests_and_collective_progress_use_current_week():
    week = "2026-12-21"

    def farm(item, xp, fulfilled):
        return {"faction": {
            "name": "goblins",
            "kitchen": {"week": week, "requests": [{"item": item, "amount": 8, "dailyFulfilled": fulfilled}]},
            "pet": {"week": week, "requests": [
                {"food": "Popcorn", "quantity": 6, "dailyFulfilled": fulfilled},
                {"food": "Buzz Doll", "quantity": 1, "dailyFulfilled": {}},
            ]},
            "history": {week: {"petXP": 1000, "collectivePet": {"totalXP": xp, "goalXP": 100, "streak": 2}}},
        }}

    farms = [farm("Egg", 70, {}), farm("Radish", 50, {"1": 1}), farm("Radish", 75.5, {"1": 2})]
    farms.extend([
        {"faction": {"name": "bumpkins", "kitchen": {"week": "2026-12-14", "requests": []}}},
        {"faction": {"name": "nightshades", "pet": {"week": week, "requests": []}}},
        {},
    ])

    goblins, nightshades = extract_faction_snapshots(farms, date.fromisoformat(week))
    assert goblins.farms_seen == 3
    assert goblins.kitchen_requests == [{"item": "Radish", "amount": 8}]
    assert goblins.pet_requests == [{"food": "Popcorn", "quantity": 6}, {"food": "Buzz Doll", "quantity": 1}]
    assert goblins.collective_pet == {"totalXP": 75.5, "goalXP": 100, "streak": 2}
    assert nightshades.faction == "nightshades"
    assert nightshades.kitchen_requests is None
    assert nightshades.pet_requests == []
    assert nightshades.collective_pet is None
