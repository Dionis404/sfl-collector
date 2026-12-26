from datetime import datetime, timezone

from collector.parsers.global_state import (
    extract_bounties,
    extract_calendar,
    extract_chores,
    extract_floating_island,
    extract_merchant,
)


def test_calendar_uses_most_common_schedule_and_keeps_event_details():
    seasonal = {"name": "doubleDelivery", "date": "2026-12-24", "weather": True}
    scheduled = {
        "name": "calendar", "date": "2026-12-25",
        "title": "Festival", "description": "An in-game event",
    }
    farms = [
        {"calendar": {"dates": [{"name": "fullMoon", "date": "2026-12-20"}]}},
        {"calendar": {"dates": [scheduled, seasonal], "doubleDelivery": {"acknowledgedAt": 123}}},
        {"calendar": {"dates": [seasonal, scheduled]}},
        {"calendar": {"dates": [None]}},
        {},
    ]

    assert extract_calendar(farms) == ([seasonal, scheduled], 2, 3)
    assert extract_calendar([{}, {"calendar": {}}]) is None
    assert extract_calendar([{"calendar": {"dates": []}}]) == ([], 1, 1)


def test_floating_island_uses_current_schedule_and_shared_shop():
    now = datetime(2026, 12, 23, 18, tzinfo=timezone.utc)
    window = {"startAt": 1798039200000, "endAt": 1798041000000}
    later = {"startAt": 1798065600000, "endAt": 1798067400000}
    stale = {key: value - 86400000 for key, value in window.items()}
    future = {key: value + 86400000 for key, value in window.items()}
    item = {"name": "Flower Coin", "type": "collectible", "cost": {"items": {"Love Charm": 1500}}}
    shop = {"Flower Coin": item}
    farms = [
        {"floatingIsland": {"schedule": [later, window], "shop": shop, "boughtAt": {"Flower Coin": 1}}},
        {"floatingIsland": {"schedule": [window, later], "shop": shop}},
        {"floatingIsland": {"schedule": [stale], "shop": {"Stale item": {}}}},
        {"floatingIsland": {"schedule": [future], "shop": {"Future item": {}}}},
        {},
    ]

    snapshot = extract_floating_island(farms, now)

    assert snapshot["schedule"] == [window, later]
    assert snapshot["shop"]["Flower Coin"] == item
    assert snapshot["shop"]["Pet Egg"]["cost"] == {"items": {"Love Charm": 10000}}
    assert set(snapshot["shop"]) == {"Flower Coin", "Pet Egg"}
    assert (snapshot["schedule_votes"], snapshot["shop_votes"], snapshot["farms_seen"]) == (2, 2, 3)
    assert extract_floating_island([farms[2]], now) is None
    assert extract_floating_island([farms[3]], now)["shop"] is None


def test_merchant_consensus_ignores_stale_visit(farm_factory):
    farms = [farm_factory(generous=True), farm_factory(), farm_factory(), farm_factory(merchant_index=-3)]
    m = extract_merchant(farms)
    assert m["visit_index"] == -2
    assert m["farms_seen"] == 3
    assert m["generous_share"] == round(1 / 3, 3)
    assert m["offers_share"] == 1.0
    assert [o["slot"] for o in m["offers"]] == [1, 5]
    assert m["opens_at"].year == 2026


def test_merchant_none_without_cave():
    assert extract_merchant([{"cave": {}}, {}]) is None


def test_chores_strip_personal_progress(farm_factory):
    chores = extract_chores([farm_factory(), farm_factory()])
    assert {c["npc"] for c in chores} == {"peggy", "miranda"}
    peggy = next(c for c in chores if c["npc"] == "peggy")
    assert peggy["task"] == "Harvest Pepper 100 times"
    assert "initialProgress" not in peggy and "completedAt" not in peggy
    assert peggy["started_at"] is not None


def test_bounties_majority_board_and_categories(farm_factory):
    farms = [farm_factory(), farm_factory(), farm_factory(bounty_ids=("zz9999",))]
    bounties = {b["id"]: b for b in extract_bounties(farms)}
    assert set(bounties) == {"76abdc", "94cb57", "ab12cd"}
    assert bounties["76abdc"]["category"] == "animal"
    assert bounties["ab12cd"]["category"] == "poppy"
    assert bounties["94cb57"]["items"] == {"Gem": 5}
