"""
Точка входа sfl-collector: несколько периодических циклов в одном процессе.

Все циклы ходят в SFL API через один RateLimiter (collector/sfl_api.py),
поэтому могут работать параллельно — запросы всё равно выстраиваются в
очередь и не превышают лимит по IP.

Запуск: python -m collector.main
"""
import asyncio
import logging
import signal

from collector import config, db, sfl_api
from collector.jobs import (
    auctions,
    farm_refresh,
    item_checks,
    marketplace,
    nightly_dump,
    scaled_refresh,
    tickets_leaderboard,
    top500_changes_archive,
    top_farms,
)

log = logging.getLogger("collector")


async def periodic(name: str, interval: float, func, *, initial_delay: float = 0) -> None:
    if initial_delay:
        await asyncio.sleep(initial_delay)
    while True:
        token=sfl_api.API_PRIORITY.set(1 if name=="marketplace" else 0)
        try:
            await func()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Цикл %s упал, следующая попытка через %.0f с", name, interval)
        finally:
            sfl_api.API_PRIORITY.reset(token)
        await asyncio.sleep(interval)


async def refresh_loop():
    # Drain a backlog without an artificial 15-second sleep AFTER each
    # request. Every actual request still passes through the rate limiter.
    await asyncio.sleep(15)
    while True:
        try:
            token=sfl_api.API_PRIORITY.set(2)
            try:
                result=await (scaled_refresh.run() if config.FARM_REFRESH_SCALED else farm_refresh.run())
            finally:
                sfl_api.API_PRIORITY.reset(token)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("farm_refresh failed")
            result={}
        await asyncio.sleep(1 if config.FARM_REFRESH_SCALED and result.get("due_left",0)>0 else config.FARM_REFRESH_POLL_SEC)


async def main() -> None:
    logging.basicConfig(
        level=config.LOG_LEVEL,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if config.FARM_REFRESH_SCALED and not config.SFL_SHARED_API_BUDGET:
        raise RuntimeError("Scaled refresh requires the shared SFL budget")
    await db.get_pool()

    tasks = []
    if config.TICKETS_ENABLED:
        tasks.append(periodic("tickets", config.TICKETS_INTERVAL_SEC, tickets_leaderboard.run))
        if config.CHANGES_ARCHIVE_ENABLED:
            # после снимка топ-500: архив изменений читает свежие top500_snapshots
            tasks.append(periodic(
                "top500_changes_archive",
                config.CHANGES_ARCHIVE_INTERVAL_SEC,
                top500_changes_archive.run,
                initial_delay=90,
            ))
    if config.TOP_FARMS_ENABLED:
        # даём лидерборду собраться первым: топ берётся из top500_snapshots
        tasks.append(periodic("top_farms", config.TOP_FARMS_INTERVAL_SEC, top_farms.run, initial_delay=30))
    if config.ITEM_CHECKS_ENABLED:
        tasks.append(periodic("item_checks", config.ITEM_CHECKS_POLL_SEC, item_checks.run_pass, initial_delay=60))
    if config.DUMP_ENABLED:
        tasks.append(periodic("nightly_dump", config.DUMP_POLL_SEC, nightly_dump.run, initial_delay=120))
    if config.MARKETPLACE_ENABLED:
        tasks.append(periodic("marketplace", config.MARKETPLACE_INTERVAL_SEC, marketplace.run, initial_delay=45))
    if config.AUCTIONS_ENABLED:
        tasks.append(periodic("auctions_list", config.AUCTIONS_LIST_INTERVAL_SEC, auctions.sync_list, initial_delay=90))
        tasks.append(periodic("auction_results", config.AUCTIONS_RESULTS_POLL_SEC, auctions.sync_results, initial_delay=100))
    if config.FARM_REFRESH_ENABLED:
        tasks.append(refresh_loop())

    if not tasks:
        log.warning("Все циклы выключены в настройках — нечего делать")
        return

    log.info("sfl-collector запущен: %s циклов", len(tasks))
    running = [asyncio.create_task(t) for t in tasks]

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            pass

    await stop.wait()
    log.info("Останавливаюсь...")
    for t in running:
        t.cancel()
    await asyncio.gather(*running, return_exceptions=True)
    await sfl_api.close()
    await db.close_pool()


if __name__ == "__main__":
    asyncio.run(main())
