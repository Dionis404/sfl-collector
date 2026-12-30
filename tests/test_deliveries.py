from collector.parsers.deliveries import DeliveryStats, classify_order, ticket_consensus


def test_classify_order_types():
    assert classify_order({"from": "grimbly", "reward": {"sfl": 0.35}}) == ("flower", 0.35)
    assert classify_order({"from": "tango", "reward": {"coins": 634, "items": {}}}) == ("coins", 634.0)
    assert classify_order({"from": "tywin", "reward": {}}) == ("tickets", 10.0)
    assert classify_order({"from": "pumpkin' pete", "reward": None}) == ("tickets", 1.0)
    assert classify_order({"from": "unknown", "reward": {}}) == ("other", 0.0)


def test_ticket_consensus_majority_and_completed_ignored(farm_factory):
    farms = [farm_factory() for _ in range(3)] + [farm_factory(tywin_items={"Iron": 7})]
    result = {r.npc: r for r in ticket_consensus(farms)}

    tywin = result["tywin"]
    assert tywin.items == {"Gold": 3.0}
    assert (tywin.votes, tywin.total, tywin.share) == (3, 4, 0.75)
    assert len(tywin.variants) == 2
    assert tywin.base_tickets == 10
    # у bert заказ выполнен — в консенсус не попадает
    assert "bert" not in result
    # монетные/Flower NPC не считаются билетными
    assert "tango" not in result and "grimbly" not in result


def test_delivery_stats(farm_factory):
    stats = DeliveryStats()
    for _ in range(2):
        stats.add_farm(farm_factory())
    rows = {(r["npc"], r["reward_type"]): r for r in stats.rows()}
    assert rows[("tango", "coins")]["orders"] == 2
    assert rows[("tango", "coins")]["avg_reward"] == 634
    assert rows[("grimbly", "flower")]["item"] == "Mashed Potato"
    assert rows[("tywin", "tickets")]["orders"] == 2


def test_exact_delivery_variants(farm_factory):
    from collector.parsers.deliveries import DeliveryVariants
    v = DeliveryVariants()
    farm = farm_factory()
    v.add_farm(farm)
    second = farm_factory()
    second["delivery"]["orders"][0]["reward"]["coins"] = 700
    v.add_farm(second)
    third = farm_factory()
    third["delivery"]["orders"][0]["items"] = {"Banana": 12}
    third["delivery"]["orders"][1]["completedAt"] = 123
    v.add_farm(third)
    v.add_farm({"delivery": {"orders": [{"from":"tango","items":{"Wood":0},"reward":{"coins":20}}, {"from":"tango","items":{"Wood":"nan"},"reward":{"coins":20}}]}})
    rows = v.rows()
    bananas = [r for r in rows if r["npc"] == "tango"]
    assert len(bananas) == 2
    assert len({r["basket_key"] for r in bananas}) == 2
    a = next(r for r in bananas if r["items"] == {"Banana":10})
    assert a["orders"] == 2 and a["avg_reward"] == 667 and a["min_reward"] == 634 and a["max_reward"] == 700
    assert next(r for r in rows if r["npc"] == "grimbly")["orders"] == 2
    assert all(r["npc"] not in ("bert", "tywin") for r in rows)
