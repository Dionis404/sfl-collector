from datetime import date

import pytest

from api import main


@pytest.mark.asyncio
async def test_empty_watchlist_does_not_query_db(monkeypatch):
    monkeypatch.setattr(main.game_data, "chapter_at", lambda: {"name": "No Watch"})
    async def no_db():
        raise AssertionError("Empty watchlist must not query the database")
    monkeypatch.setattr(main.db, "get_pool", no_db)
    assert await main.chapter_tracked_items() == {"date": None, "chapter": "No Watch", "rows": []}


@pytest.mark.asyncio
async def test_only_selected_pairs_returned_and_unobserved_items_are_not_zero(monkeypatch):
    name = "Cave Dwellers"
    day = date(2026, 12, 19)
    watch = [
        {"name": "Fish Trap", "type": "wearable", "origin": "Luxury Chest"},
        {"name": "Mushroom Chicken", "type": "collectible"},
        {"name": "Missing", "type": "collectible"},
    ]
    class Pool:
        async def fetchval(self, query, chapter):
            assert chapter == name
            return day
        async def fetch(self, query, chapter, snapshot_day):
            assert (chapter, snapshot_day) == (name, day)
            return [
                {"item": "Fish Trap", "item_type": "collectible", "holders": 99, "total": 99},
                {"item": "Fish Trap", "item_type": "wearable", "holders": 2, "total": 3},
                {"item": "Mushroom Chicken", "item_type": "collectible", "holders": 0, "total": 0},
                {"item": "Duende Hat", "item_type": "wearable", "holders": 20, "total": 30},
            ]
    async def get_pool():
        return Pool()
    monkeypatch.setattr(main.game_data, "chapter_at", lambda: {"name": name})
    monkeypatch.setattr(main.game_data, "chapter_watchlist", lambda _name: watch)
    monkeypatch.setattr(main.db, "get_pool", get_pool)
    result = await main.chapter_tracked_items()
    assert result["date"] == day
    assert [(r["item"], r["total"], r["origin"]) for r in result["rows"]] == [
        ("Fish Trap", 3, "Luxury Chest"), ("Mushroom Chicken", 0, None)
    ]
