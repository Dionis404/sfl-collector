# sfl-collector

Сборщик игровых данных Sunflower Land для сайта goblincodex. Единственный сервис,
который ходит в SFL Community API: собирает данные в БД `sfl` и отдаёт их сайту
через единый API (`sfl-api`, бывший `sfl-collector-api` — старое имя осталось
сетевым алиасом).

Поглощённые сервисы: цены маркетплейса (бывший sfl-price-service), сбор аукционов
(бывший сбор из auctioneer-bot), кэш ферм и API для сайта (бывший goblin-api).

| Что собирается | Откуда | Как часто | Таблица |
|---|---|---|---|
| Лидерборд тикетов (топ-500 + фермеры бота) | `ticketLeaderboard` | раз в час | `top500_snapshots`, `ticket_leaderboard_snapshots` |
| Торговец в пещере | `farm.cave.merchantVisit` по топ-100 | раз в час | `cave_merchant_visits` |
| Задания недели | `farm.choreBoard.chores` по топ-100 | раз в час | `weekly_chores` |
| Баунти-борд (животные / Поппи) | `farm.bounties.requests` по топ-100 | раз в час | `bounty_requests` |
| Доставки за билеты (общая очередь) | консенсус `farm.delivery.orders` по топ-100 | раз в час | `ticket_delivery_consensus` |
| Календарь событий | самый частый набор `farm.calendar.dates` по топ-100 | раз в час | `calendar_event_snapshots` |
| Прогноз погоды | самый частый прогноз `farm.weather.forecast` по топ-100 | раз в час | `weather_forecast_snapshots` |
| Love Island: окна открытия и витрина с ценами | `farm.floatingIsland.schedule` и `farm.floatingIsland.shop` по топ-100 | раз в час | `floating_island_snapshots` |
| Фракции: неделя, заказы кухни и питомца, общий XP и цель питомца | `farm.faction` по топ-100, при необходимости — фермы из `FACTION_SOURCE_FARM_IDS` | раз в час | `faction_week_snapshots` |
| Доставки за монеты и Flower (статистика) | ночной дамп, все активные фермы | раз в сутки | `delivery_stats_daily` |
| У кого из топа есть предмет | аукционы, ручной запрос, ночной дамп | по событию | `item_checks`, `item_check_owners` |
| Мутанты главы и магазин Стеллы: сколько игроков владеет | ночной дамп (все активные + топ) | раз в сутки | `chapter_item_stats_daily` |
| Профили топ-500: опыт, уровень, возвышение, предметы главы (Grinx's Hammer в главе 16) | ночной дамп | раз в сутки | `top_player_profiles` |
| Опыт/уровень/возвышение топ-500 — последние значения | лидерборд (без лишних запросов) | раз в час | `top_player_latest` |
| История баунти-борда | цикл по топу | при смене состава | `bounty_board_snapshots` |
| Цены всех торгуемых предметов (change-log) | `marketplaceActivity` | каждые 5 мин | `sfl_resource_prices` |
| Курс $/FLOWER | из того же ответа (`flowerPrice`) | каждые 5 мин | `flower_price_history` |
| Список аукционов + результаты | `auctions`, `auctionResults` | сутки / каждые 2.5 мин | `auctions`, `auction_results` (владелец схем — auctioneer-bot) |
| Статы всех активных ферм | ночной дамп | раз в сутки | `farm_stats_daily` → `farmers`, `farm_cache` |
| Кэш ферм по запросу сайта (калькулятор) | очередь `farm_refresh_queue` | каждые 15 с | `farm_cache` (владелец схем исторически — goblin-bot) |

## Как это работает

```
                ┌──────── sfl-collector (единственный клиент Community API) ────────┐
SFL API  ◄──────┤ RateLimiter: 1 запрос / 10 с, на 429 — пауза и повтор               │
                │  ├─ tickets       лидерборд тикетов             (1+ запрос в час) │
                │  ├─ top_farms     getFarms топ-100              (1–4 запроса в час)│
                │  ├─ item_checks   аукционы + ручные проверки    (по событию)       │
                │  ├─ marketplace   цены маркетплейса             (1 запрос / 5 мин) │
                │  ├─ auctions      список (сутки) + результаты   (по одному / 2.5 мин)│
                │  ├─ farm_refresh  очередь обновления farm_cache (по одному / 15 с) │
                │  └─ nightly_dump  манифест (1 запрос) + файл с CDN (без лимита)    │
                └──────────────────────────────┬────────────────────────────────────┘
                                               ▼
                                      Postgres, БД "sfl"
                                               ▼
                    sfl-api (только чтение БД)  ──shared-net──►  goblincodex (Astro SSR)
```

Один образ — три контейнера: `migrate` (одноразовый), `sfl-collector` (сборщики),
`sfl-api` (FastAPI). Порт API наружу не публикуется: сайт ходит по `shared-net`
на `http://sfl-api:8000` (старое имя `sfl-collector-api` работает как алиас).

Эндпоинты sfl-api: `/sfl/*` (игровые данные), `/sfl/prices/*` (цены и курс Flower),
`/farm/{id}`, `/farms`, `POST /farm/{id}/refresh` (кэш ферм),
`/api/tickets/top500`, `/api/auctions*`, `/community/farmers`,
`/api/community/posts/{id}/image`.

Историю аукционов можно читать страницами через `GET /api/auctions?history=true&limit=100&offset=0`.
Увеличивайте `offset` на число полученных записей, пока страница не вернёт меньше `limit`.
По умолчанию `limit=20`, максимум 100. При фильтрации передавайте тот же `item_name` на каждой странице.

**Лимит API — по IP** (~1 запрос в 5 с, при перегрузе 1 в 10 с) и общий для всех сервисов
на VPS. Второй ключ его не увеличивает. Поэтому все запросы идут через один `RateLimiter`,
а остальные сервисы читают данные из БД.

### Опциональные пакетные обновления ферм

По умолчанию очередь работает как прежде, через одиночный GET.
Экспериментальный флаг `FARM_REFRESH_USE_BATCH=true` разрешает одному циклу
запрашивать до `min(FARM_REFRESH_BATCH, FARM_REFRESH_BATCH_SIZE)` конкретных ID
через документированный, но deprecated [POST /community/getFarms](https://sunflower-land.com/community-docs/).
Предел API — 100 ID, размер ответа ограничен, поэтому рекомендуемый размер — 20.
При включении выставьте также `FARM_REFRESH_BATCH=20`. Это не увеличение
лимита запросов, все запросы идут через существующий RateLimiter.

`skipped`, отсутствующий ID и неполный ответ не означают, что ферма не существует.
Одиночный fallback ограничен `FARM_REFRESH_SINGLE_FALLBACK_MAX` на цикл (по умолчанию 2).
При 429 / ошибке авторизации / недоступности сервера пакет не разворачивается
в одиночные запросы: повтор откладывается с backoff, учитывается Retry-After.
Устаревший endpoint при явном отказе временно отключается на 15 мин.
Negative cache действителен только после 404 одиночного GET.
Ночная выгрузка и аналитический top_farms не меняются.

Успешный пакетный снимок хранится в прежней обёртке `{id, farm}` с дополнительным
`_collector: {source: "community_batch", observedAt: "<ISO UTC>"}`.
`farm_cache.updated_at` = ровно observedAt. Это время получения ответа, не время
сохранения состояния игроком; игровое updatedAt не придумывается. Ночной
дамп такого маркера не имеет. Перед включением согласуйте обработку источника
с ботом и проверьте актуальность реальных снимков на dev.

При интервале RateLimiter 10 с верхняя граница — 6 API-запросов в минуту
на **все** задачи, без учёта сетевых задержек и частичных ответов. Пачка из 20
даёт теоретически до 120 ферм/мин, но не гарантирует такую скорость и не
заменяет расчёт таймеров между снимками. Пакеты по 100 могут часто быть
неполными. Списковый GET /community/farms — постраничный обход каталога,
а не замена выборке конкретных ID.

### Общие данные — консенсус по топу
Торговец, задания и баунти одинаковы у всех игроков, но лежат внутри каждой фермы.
Коллектор берёт топ-100 лидерборда (они заходят каждый день) и выбирает самый частый
вариант — так ферма со старым состоянием не подменит текущие данные.
Поля `offers_share` и `generous_share` у торговца показывают, насколько топ согласен.

### Доставки
- `reward.sfl` — Flower, `reward.coins` — монеты: у каждой фермы свои → статистика по дампу.
- Пустой `reward` у NPC из `TICKET_REWARDS` — билеты. Очередь общая (сдал/пропустил — пришла
  следующая), поэтому «текущая» доставка — самый частый открытый заказ у топа (`share` — доля).
- API не отдаёт количество билетов: оно считается в игре
  (`src/features/game/events/landExpansion/deliver.ts`). В БД хранится база
  (`base_tickets`); сверху +2 за VIP, +1 за каждый бонусный предмет главы, x2 в doubleDelivery.

### Предметы у топа
- **`auction_end`** — как только Аукционист сохранил `auction_results`: победители ∩ топ-200.
  Без запросов к API.
- **`auction_plus_1h`, `auction_plus_24h`** — фактическое владение через 1 и 24 часа после конца
  аукциона (ловит покупки на маркетплейсе). Топ-200 = 2–4 запроса `getFarms`.
- **`nightly_YYYY-MM-DD`** — по каждому дампу для аукционов за последние 14 дней, по топ-500.
- **`manual`** — из админки сайта: строка в `item_check_requests` (не чаще раза в 10 минут).
- Тип `nft` (питомцы, buds) пока пропускается — у них свои структуры в ферме.

## Структура

```
collector/
  config.py           настройки из env
  db.py, migrate.py   пул asyncpg и автоприменение миграций
  sfl_api.py          клиент API: лимит, повторы на 429, getFarms с дозапросом skipped, стрим дампа
  runs.py             журнал запусков (collector_runs), последний топ лидерборда
  parsers/            чистые функции разбора фермы (покрыты тестами)
    deliveries.py     типы доставок, консенсус по билетам, статистика
    global_state.py   торговец, задания, баунти
    items.py          поиск предмета, победители аукциона
  jobs/               задачи: tickets_leaderboard, top_farms, item_checks, nightly_dump
  main.py             запуск всех циклов
api/main.py           API для сайта (FastAPI, только чтение + очередь ручных проверок)
migrations/001_init.sql
tests/
```

Время в `at` / `from` / `to` можно передавать со смещением (`2026-10-26T03:00:00+03:00`)
или без него — тогда оно считается в часовом поясе `tz` (по умолчанию `UTC`).
Снимки топа делаются раз в час, поэтому ответ показывает и запрошенный момент (`requested_at`),
и время реального снимка (`taken_at`, `lag_minutes`).

## Данные игры (главы, мутанты, магазин Стеллы, уровни)

Коллектор не хранит списки предметов в коде: они лежат в `collector/data/game_data.json`,
который генерируется из исходников игры:

```bash
python scripts/sync_game_data.py          # скачать с GitHub sunflower-land (ветка main)
```

Что попадает в файл: даты и номера глав (`chapters.ts`), мутанты каждой главы — курица,
корова, овца, цветок, рыбы (`chapterMutants.ts`), магазин Стеллы по уровням
(`megastore.ts`), таблица опыта и константы возвышения (`level.ts`).
Текущая глава определяется по датам автоматически. **Запускать скрипт нужно, когда в игре
меняется магазин или выходит новая глава**, затем закоммитить JSON и собрать образ.

Уровень считается как в игре (`getAscensionLevel` / `getTotalBumpkinLevel`):
`ascension` — уровень возвышения (0 — не возвышался), `level` — уровень внутри него
(1..150 до возвышения, 0..50 после), `total_level` — сквозной (A1 L1 = 151, A2 L25 = 225).

## API для сайта

Базовый адрес внутри `shared-net`: `http://sfl-collector-api:8000`. Документация Swagger —
`/docs` (открывается изнутри сети, например через SSH-туннель).

| Метод | Путь | Что отдаёт |
|---|---|---|
| GET | `/health` | проверка живости и доступа к БД |
| GET | `/sfl/status` | последний запуск каждого сборщика (для «обновлено N минут назад») |
| GET | `/sfl/calendar/current` | события календаря, действующая и предстоящая погода с `weather: true`, `starts_at`, `ends_at` и `state` |
| GET | `/sfl/love-island/current` | текущие и ближайшие окна острова и дневная витрина `shop` с ценами |
| GET | `/sfl/factions/pet-boosts` | бонусы фракционного питомца +50% XP на текущую и следующую недели |
| GET | `/sfl/merchant/current` | текущий визит торговца: предложения, `opens_at`, `closes_at`, `next_opens_at` |
| GET | `/sfl/merchant/history?limit=20` | прошлые визиты |
| GET | `/sfl/chores/current` | задания текущей недели |
| GET | `/sfl/bounties/current?category=animal\|poppy` | баунти-борд |
| GET | `/sfl/deliveries/tickets` | текущие билетные доставки (`items`, `base_tickets`, `share`, `variants`) |
| GET | `/sfl/deliveries/stats?type=coins\|flower\|tickets&npc=&date=` | статистика по ночному дампу |
| GET | `/sfl/items/{name}/owners?history=1` | последние проверки владения предметом у топа |
| GET | `/sfl/auctions/{auction_id}/top-owners` | все проверки по аукциону + `new_owners` (кто появился с прошлой проверки) |
| GET | `/sfl/chores/history?weeks=8` | задания по неделям |
| GET | `/sfl/bounties/history?boards=8&category=` | составы баунти-борда во времени |
| GET | `/sfl/deliveries/tickets/history?npc=&days=14` | как менялся билетный заказ у NPC (одинаковые снимки склеены) |
| GET | `/sfl/chapter/current` | текущая глава и её предметы: мутанты + магазин Стеллы |
| GET | `/sfl/chapter/items?date=&source=mutant\|megastore` | сколько игроков владеет предметами главы (все активные и топ) |
| GET | `/sfl/top/snapshot?at=2026-10-26T03:00&tz=Europe/Moscow` | как выглядел топ-500 лидерборда в момент `at` (последний почасовой снимок не позже него) |
| GET | `/sfl/top/compare?from=2026-10-25T23:00&to=2026-10-26T03:00&tz=Europe/Moscow` | сравнение двух моментов: место и билеты тогда/сейчас, изменение места, сколько билетов набрал, кто вошёл в топ и кто выпал |
| GET | `/sfl/top/snapshots?date=2026-10-26&tz=Europe/Moscow` | в какое время за день есть снимки топа |
| GET | `/sfl/top/latest?limit=500` | опыт/уровень/возвышение топа, обновляется каждый час |
| GET | `/sfl/top/profiles?date=&limit=500` | профили топа по дампу + отслеживаемые предметы |
| GET | `/sfl/top/watched/{item}` | кто из топа владеет отслеживаемым предметом (напр. `Grinx's Hammer`) |
| POST | `/admin/item-checks` | поставить ручную проверку в очередь (заголовок `X-Admin-Token`) |
| GET | `/admin/item-checks/{id}` | статус ручной проверки и владельцы (заголовок `X-Admin-Token`) |

Для уведомлений бот хранит уже отправленные `id`. У витрины Love Island один ID на день UTC.
У бонуса фракции ID сохраняется при переходе из `scheduled` в `active`.
Для объявления именно о достижении восьмой недели серии используйте `milestone=true`.
Бонус начинается со следующего понедельника UTC и в игре применяется к игрокам, выполнившим условия участия.

Пример тела `POST /admin/item-checks`:
```json
{"item_name": "Pumpkin Hat", "item_type": "wearable", "top_n": 200}
```
Ответ `202`: `{"id": 1, "status": "pending", "queue_position": 1, ...}`. Коллектор выполняет
ручные проверки не чаще раза в 10 минут (`ITEM_CHECKS_MANUAL_COOLDOWN_SEC`).

`ADMIN_TOKEN` знает только сервер сайта: форма в админке Astro отправляет запрос со стороны
SSR, токен не попадает в браузер. Если `ADMIN_TOKEN` не задан, админские эндпоинты отвечают 503.

### Подключение на сайте (Astro SSR)
```ts
// .env сайта: SFL_DATA_API_URL=http://sfl-collector-api:8000
const API = import.meta.env.SFL_DATA_API_URL;

export async function getMerchant() {
  const r = await fetch(`${API}/sfl/merchant/current`);
  return r.ok ? r.json() : null;   // 404 — данных ещё нет
}

// только на сервере (endpoint/action Astro), не в клиентском коде!
export async function requestItemCheck(item_name: string, item_type: "wearable" | "collectible") {
  const r = await fetch(`${API}/admin/item-checks`, {
    method: "POST",
    headers: { "content-type": "application/json", "x-admin-token": import.meta.env.SFL_ADMIN_TOKEN },
    body: JSON.stringify({ item_name, item_type, top_n: 200 }),
  });
  return r.json();
}
```

## Деплой

### Автоматический (после настройки)
1. Один раз: Portainer → Stacks → `sfl-collector` → **GitOps updates** → включить,
   Mechanism **Webhook**, включить **Re-pull image** → скопировать URL вебхука.
2. Один раз: GitHub → репозиторий → Settings → Secrets and variables → Actions →
   **New repository secret** `PORTAINER_WEBHOOK_URL` = этот URL.
3. Дальше любой новый тег `v*` (или ручной запуск workflow) → тесты → сборка образа →
   Portainer сам пересоздаёт стек.

### Первичная установка

1. Создать тег: `git tag v0.1.0 && git push --tags` → GitHub Actions прогонит тесты и соберёт
   `ghcr.io/dionis404/sfl-collector`.
2. Пакет в GHCR по умолчанию приватный — Portainer должен иметь доступ к registry
   (как для goblin-bot).
3. Portainer → Stacks → Add stack → Repository → этот репозиторий, compose `docker-compose.yml`.
   Переменные окружения — из `.env.example` (минимум `DB_PASSWORD`, `SFL_API_KEY`, `ADMIN_TOKEN`).
4. Пользователю БД нужны права CREATE TABLE в `sfl` (миграции) и SELECT/INSERT/UPDATE на
   `farmers`, `auctions`, `auction_results`.

### Переключение лидерборда из goblin-bot
Пока обе системы собирают лидерборд, в `top500_snapshots` будут двойные снимки. Порядок:
1. В goblin-bot: выключить `tickets_leaderboard_loop` и снизить `API_RATE_PER_SEC` до `0.15`
   (сейчас по умолчанию 2 запроса в секунду — в 10 раз выше лимита API).
2. Задеплоить goblin-bot, затем sfl-collector.
   До этого можно стартовать коллектор с `TICKETS_ENABLED=false`.

Еженедельный отчёт и сброс `tickets_excluded` в начале главы остаются в goblin-bot — они
работают с теми же таблицами.

## Запуск локально

```bash
pip install -r requirements-dev.txt
cp .env.example .env            # заполнить DB_* и SFL_API_KEY
python -m collector.migrate
python -m collector.jobs.top_farms        # любой job можно запустить отдельно
python -m collector.jobs.nightly_dump --force
python -m collector.main                  # все циклы
uvicorn api.main:app --port 8000          # API для сайта
```

Тесты: `pytest -q`. Интеграционные тесты и тесты API на настоящем Postgres (в CI гоняются автоматически) (пересоздаёт схему — только
тестовая БД!): `COLLECTOR_TEST_DB="127.0.0.1:5432:sfl_test:user:pass" pytest -q`.

### Ручной список предметов для обзора главы

В `collector/data/chapter_watchlist.json` ключ — точное название главы, значение —
массив объектов `{"name":"Название из игры","type":"collectible","origin":"Из сундука"}`.
Тип `wearable` читается из гардероба, `collectible` — из инвентаря. Поле
`origin` необязательное и служит только подписью: владение не показывает,
каким способом конкретная ферма получила предмет. Без списка блок не показывается.
После изменения списка перезапусти collector и sfl-api; новым предметам нужен
следующий ночной снимок. Существующий API статистики по Стелле и мутантам не меняется.

### Scaled refresh preview (200–300 subscriptions)

This feature branch is **not deployed**. The production collector and public
notification gate are unchanged. Test only with an isolated database and a
mock API; do not generate 300 real SFL requests to benchmark it.

The preview coordinates two existing services with the same conservative
10-second-after-response budget. Enable **together** (after applying migration
011 in the collector's test DB and migration 018 in the bot's test DB):

- collector and internal sfl-api: `FARM_REFRESH_SCALED=true`;
- collector and bot: `SFL_SHARED_API_BUDGET=true`;
- bot: `SFL_SCALED_NOTIFICATIONS=true`.

Defaults are all false. Do not mix a scaled limiter with an old process that
contacts the game independently. The batch endpoint is deprecated, so leave
the feature in the isolated preview until its real response-size distribution
has been measured with a small authorized pilot.

Queue: unique farm ID, stable enqueue age, priorities (urgent 2, normal 1,
idle 0), 5-minute recoverable leases, guarded commits, retry backoff. Age
promotion after two minutes prevents starvation. Explicit website refreshes
and first-time lookups share priority 2 with urgent notifications. Global
request order is farms (site/bot) → marketplace prices → other background
jobs, with aging to avoid starvation of the latter. One worker drains ready
batches without a second 15-second sleep; coalesces small groups up to 10
seconds urgent/25 seconds normal. Starts at 20 IDs, grows cautiously up to 40,
shrinks on partial responses, re-batches skipped IDs, and eventually verifies
unresolved IDs with a bounded individual GET. API outages never trigger a
100–500-call background fallback. Official 429 Retry-After is respected across
both processes; cross-process waiting tickets expire after 30 seconds if the
requester dies. All calls still use the same documented limit.

Bot: 100 due subscribers per pass, bounded concurrency 3, 50 new admissions
per pass, queue cap 400, stable projected timer cache, 2-minute urgent checks,
5-minute active discovery, 10-minute idle discovery. In queue pressure,
nonurgent checks stretch to 7/15 or 10/20 minutes, never the urgent tier.
Old snapshots only determine *when to refresh*, never authorize stale
notifications. Quiet hours and all public/pilot access guards are preserved.

Telemetry: internal `GET /sfl/api-usage?hours=1` returns request counts by
service/normalized operation/status and average API/wait time, with 1–168
hour windows. No credentials, farm IDs or raw URLs. Existing `/sfl/status`
also exposes batch-returned, skipped and queue-depth counters.

Capacity model: `PYTHONPATH=. python scripts/simulate_farm_capacity.py` assumes
a 1.5 s response + 10 s gap, 40 background requests/hour, and mixed activity
20% urgent, 60% active, 20% idle. It is not a live benchmark. At 300 farms,
a synthetic 20-ID payload cap produces 272 total calls/h, P95 urgent queue
wait 22.5 s, and zero remaining due requests in the modeled hour. At a 12-ID
cap, adaptive pressure yields 311 calls/h, P95 urgent wait 52.5 s, and zero
remaining due requests. All 300 urgent together saturates the modeled budget
(P95 wait 87 s, 80 pending at hour-end); a universal two-minute guarantee
requires larger actual batches or a higher official quota.
The isolated PostgreSQL CI test enqueues and drains 300 unique synthetic
farms, forces partial batch results and lease expiry, and checks saved
provenance and request counts.
