# C29 «Рекламні кампанії» – спільний проєкт курсів «Обмін даними у Web-застосунках» і «Технології розподілених систем»

## 1. Курс і тема

- Курси: «Обмін даними у Web-застосунках» (частина `web/`) і «Технології розподілених систем» (частина `dpc/`), викладач Андрій Ковтуненко.
- Тема: C29 «Рекламні кампанії» (спільна картка двох курсів).
- Група ІТІНФ-23-2. Склад команди – розділ 9.

## 2. Проєкт

Рекламодавець веде кампанії з бюджетом, а кожен клік по оголошенню списує ціну з бюджету. Кліки сайту приймає частина Web, кліки партнерської мережі – частина DPC. Обидві частини списують з **одного** бюджету за **одним** правилом. Аналітика DPC рахує кліки з урахуванням втоми аудиторії, будує звіт CTR і витрат, панель показів наживо та регулює темп показів.

| | |
|---|---|
| Ролі | `user` – рекламодавець (alice, bob), `staff` – модератор (moderator) |
| Головна операція Web | `POST /v1/charges` – списати клік сайту (у картці `POST /campaigns/{id}/clicks`; тіло з `campaign_id`, бо так шлях не містить параметра й перевірку можна запустити на демоданих) |
| Головна операція DPC | `POST /v1/clicks` – клік партнерської мережі в обмежену чергу (202) |
| Стани кампанії | `draft → active` (публікація в рекламній мережі) `→ paused` (модератор) `\| finished`; `draft → cancelled` |
| Стани кліку DPC | `queued → processing → done \| rejected \| failed` |
| Інваріанти | `spent_minor ≤ budget_minor`; `spent_minor` = сума всіх списань; кожен `click_id` списується один раз (PRIMARY KEY `click_charge.click_id`) |
| Гроші | цілі копійки (`*_minor`, bigint) і валюта `UAH`; клік, що перевищив би бюджет, відхиляється повністю |
| Час | `timestamptz`, у API – RFC 3339; події потоку – UTC з `Z`, точність мс; денний ліміт – за датою в зоні рекламодавця (`app_user.tz`) |
| Зовнішня система | рекламна мережа (`web/tools/external-sim`): `POST /publish`, 2–6 с, 15 % «креатив відхилено», 5 % тимчасово недоступна |
| Розрахунок ЛР2 | кліки з утомою аудиторії `c(t) = A·e^(−kt)` на `[0; T]`, еталон через первісну `−(A/k)·e^(−kt)` |
| Зміна ЛР6 | денний ліміт витрат поруч із загальним бюджетом; кампанії без ліміту працюють за старим правилом |

## 3. Архітектура

```text
 браузер (web/client, :8081) ──HTTP──► nginx :8080 ──least_conn──► app-a | app-b ──► PostgreSQL
            │                              │                           │ outbox у тій самій транзакції
            └──WebSocket /v1/ws────────────┴──► gateway-a | gateway-b   ▼
                                                   ▲            publisher ──► Kafka: domain-events, notifications
                                                   └──── notifications (своя група кожного шлюзу)
                                     worker (група worker) ◄── domain-events ──► рекламна мережа (external-sim)

 партнерська мережа / tools ──► api :8000 ──► обмежена черга ──► Ray-задачі (перевірка шахрайства)
                                   ▲                                     │ POST /internal/effects
                                   └──────── приймач ефектів ◄───────────┘──► PostgreSQL (той самий бюджет)
 spark-runner ──► Spark (master + 2 workers): звіт з Parquet   │   Kafka impressions ──► stream (Spark) ──► panel_window
 etcd ◄── coordinator-a | coordinator-b (оренда ролі, покоління) ──► api /internal/pace (перевірка покоління в БД)
```

Шари коду однакові в обох частинах: `api/` (HTTP, моделі з контракту) → `services/` (правила, транзакції, події) → `repositories/` (лише SQL). Моделі запитів і відповідей генеруються з `web/openapi.yaml` і `dpc/openapi.yaml` у спільний пакет `shared/c29_shared` (`sh tools/gen-contracts.sh`); там же єдине правило списання `shared/c29_shared/budget.py`.

Шлях кліку сайту: клієнт → nginx → app-a/app-b → одна транзакція (ключ ідемпотентності, `click_charge`, умовний `UPDATE campaign_budget`, сповіщення й події в outbox) → publisher → Kafka → шлюзи → WebSocket клієнта.

Шлях кліку партнера: `POST /v1/clicks` → рядок `click_request` і місце в черзі → обробник бере з черги → Ray-задача перевіряє шахрайство (50–300 мс) → приймач ефектів в одній транзакції: ключ `click_id`, те саме правило списання, рішення в `click_effect` → стан `done`/`rejected`.

### Спільний проєкт

| Що | Хто змінює | Як дізнається інша частина |
|---|---|---|
| `campaign`, стан кампанії, публікація | Web | DPC читає стан у правилі списання (`status = 'active'`) |
| `campaign_budget.spent_minor` | Web – кліки сайту, DPC – кліки партнерів; кожна частина лише власні запити | спільна таблиця; перевірка й зміна – один умовний `UPDATE` у `budget.charge_click`, тому одночасні кліки двох частин не перевищують бюджет |
| `click_charge` | обидві, поле `channel` = `web` або `dpc` | спільний ключ `click_id`: той самий клік другою частиною дає `already-charged` |
| звіт, панель, темп показів | DPC | бюджет не змінюють (розділ 6 картки) |

Спільні ідентифікатори – `click_id`, `campaign_id`. Повтор запиту зберігає ідентифікатор: Web – `Idempotency-Key`, DPC – `click_id` і `Idempotency-Key` (Д3.3). Якщо частина Web не запущена, кліки сайту відтворює `tools/workload/c29_race.py`; без DPC – `POST /v1/charges` працює сам.

Наскрізний приклад (`checks.yaml`, `scenario`): alice списує клік сайту кампанії `c-dpc` (201) → партнер надсилає клік тієї ж кампанії в DPC (202) → обробка `done` → `GET /v1/campaign-budget/c-dpc` показує обидва списання і `invariant_ok: true`; у клієнті Web з'являється «витрати наживо».

## 4. Структура репозиторію

| Шлях | Призначення |
|---|---|
| `compose.yaml` | спільний запуск: PostgreSQL, міграції, Kafka; підключає `web/compose.yaml`, `dpc/compose.yaml` |
| `migrations/` | SQL-міграції обох частин, `099_demo_data.sql` – демодані; `configs/migrate/migrate.sh` – застосування |
| `shared/c29_shared/` | моделі, згенеровані з обох OpenAPI, і спільне правило списання |
| `web/openapi.yaml`, `web/asyncapi.yaml` | контракт HTTP і подій частини Web |
| `web/server/app/` | `api/`, `services/`, `repositories/`; `gateway.py`, `publisher.py`, `worker.py`, `serve.py`, `backfill.py` |
| `web/client/` | клієнт: `api.js` (запити, повтори), `live.js` (WebSocket і стрічка), `index.html` |
| `web/tools/` | `external-sim` (рекламна мережа), `rolling-update.sh` |
| `web/compat/client-v1.json` | збережені запити старого клієнта (О6.2) |
| `dpc/openapi.yaml` | контракт частини DPC |
| `dpc/api/app/` | `api/`, `services/`, `repositories/`, `ray_tasks.py`, `serve.py` |
| `dpc/spark/jobs/` | `report.py` (звіт), `stream.py` (потік); `dpc/spark/runner.py` – запуск задач |
| `dpc/coordinator/` | координатор ролі через etcd |
| `dpc/tools/` | генератори даних, `compare.py`, `load.py`, `bench_table.py`, `jsonl_to_kafka.py`, `spark_stages.py`, `etcd_watch.py` |
| `tools/workload/` | засіб навантаження з комплекту й сценарії `c29_race.py`, `c29_load.py` |
| `checks.yaml` | налаштування перевірки для обох частин і наскрізний сценарій |

## 5. Збирання й запуск

Потрібно: Docker з Compose v2 (8–10 ГБ пам'яті для Docker), [uv](https://docs.astral.sh/uv/) для засобів на хості. Усі команди – з кореня проєкту.

```bash
cp .env.example .env
docker compose up -d --build          # перший запуск збирає образи (кілька хвилин)
docker compose ps                     # migrate і kafka-init мають завершитися з кодом 0
```

Клієнт Web (окремо від Compose): `python3 -m http.server 8081 --bind 127.0.0.1 --directory web/client`, далі http://localhost:8081. Облікові записи: `alice / alice-pass`, `bob / bob-pass` (user), `moderator / moderator-pass` (staff). Токен API DPC – `dev-token`.

Дані DPC (ЛР4, ЛР5) – генераторами комплекту:

```bash
docker compose exec api python /tools/generator/generate_history.py /tools/generator/history.json \
    --out /data --extend /tools/generator/columns_c29.py --jobs 2           # 200 000 рядків, s-news ~40 %
uv run --python 3.14 dpc/tools/generator/generate_events.py dpc/tools/generator/impressions.json --scenario sdk --out data/events-sdk.jsonl
uv run dpc/tools/jsonl_to_kafka.py data/events-sdk.jsonl impressions --key campaign_id --bootstrap localhost:9094
```

| Адреса | Що |
|---|---|
| http://localhost:8080 | Web API через nginx (app-a :8001, app-b :8002, шлюзи :8091, :8092) |
| http://localhost:8090 | рекламна мережа (`/effects`, `/admin/unavailable?seconds=N`) |
| http://localhost:8000 | DPC API |
| http://localhost:8265, :8280, :4040, :4041 | Ray dashboard, Spark master, задача звіту, потік |
| localhost:5432, :9094, :2379 | PostgreSQL (app/app), Kafka, etcd |

## 6. Лабораторні роботи

### Частина Web

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О1.1 модель | розділ 2; `migrations/001–005` | стани й інваріанти вище |
| О1.2 схема | `migrations/001_users_campaigns.sql`, `002` | PK/FK, NOT NULL, CHECK `spent ≤ budget`, UNIQUE, копійки + валюта, `timestamptz` |
| О1.3 контракт | `web/openapi.yaml` (OpenAPI 3.1, приклади, Problem Details) | `npx @redocly/cli lint web/openapi.yaml` |
| О1.4 головна операція | `services/charges.py`, `shared/c29_shared/budget.py` | 201 + `Location`; 404 для відсутньої кампанії; 409 `budget-exhausted`, `campaign-not-active` |
| О1.5 список із курсором | `services/campaigns.py` (`page`, курсор = base64 (created_at, id)) | `GET /v1/campaigns?limit=2`, далі `cursor=...`; поганий курсор – 400, `limit=99` – 422 |
| О1.6 служба | `api/service.py`, `middleware.py`, `jsonlog.py` | `/health`; заголовки `X-Request-ID`, `X-Instance`; рядок JSON на запит із шаблоном маршруту |
| О1.7 клієнт | `web/client` | вхід, усі сторінки списку, клік, створення, Problem Details у журналі, невідомі поля не заважають |
| О2.1 інваріант | один `UPDATE ... WHERE spent + cpc <= budget` під блокуванням рядка | дослід 1 (розділ 7) |
| О2.2 ідемпотентність | `services/idempotency.py`, таблиця `idempotency_key` | без ключа – 400; повтор – та сама відповідь; інше тіло – 422; одночасно той самий ключ – 409; прострочені ключі видаляються пачками по 500 |
| О2.3 втрачена відповідь | `fault("after_commit_before_response")` у `services/charges.py` | розділ 8: повтор через app-b повертає збережену відповідь, списання одне |
| О2.4 повтори в клієнті | `web/client/api.js` (`call`) | експоненційна пауза з jitter, `Retry-After`, повтор лише з тим самим ключем, «результат невідомий» |
| О3.1 вхід | `services/auth.py`, `user_session` | непрозорий токен, у БД – SHA-256; pbkdf2-хеш пароля; працює через обидва екземпляри |
| О3.2 доступ | умова власника в SQL (`repositories/campaigns.py`) | чужа кампанія, клік, операція – 404; поля `status`, `user_id`, `version`, бюджет у PATCH – 422; `pause` не модератором – 403 |
| О3.3 CORS | `main.py` (`CORSMiddleware`, лише `CLIENT_ORIGIN`) | OPTIONS з `Origin: http://localhost:8081` – дозволено, з іншого – 400 |
| О3.4 клієнт | `index.html` | вхід, вихід, після 401 токен забувається |
| О4.1 довга операція | `POST /v1/campaigns/{id}/publications`, `services/publications.py` | 202 + `Location /v1/operations/{op}` + `Retry-After`; повтор з тим самим ключем – та сама операція; чужа операція – 404 |
| О4.2 outbox | `services/events.py`, `publisher.py` | `FOR UPDATE SKIP LOCKED`, позначка після `acks=all`; id події стабільний; ключ = id кампанії |
| О4.3 обробник | `worker.py`, `services/publishing.py` | ключ для мережі = id операції, тайм-аут 10 с; 503/тайм-аут – повтор 1…10 с; одна транзакція: позначка `processed_message`, результат, стан кампанії, сповіщення, подія |
| О4.4 відмови | `publisher_before_send`, `after_external_before_commit` | розділ 8 |
| О4.5 клієнт операції | `waitOperation` в `api.js` | опитування з `Retry-After` до `succeeded`/`failed` |
| О5.1 квитки | `services/notifications.py`, `gateway.py` | квиток на 30 с, одноразовий; `Origin` і квиток – до `accept()`; вихід закриває WebSocket сесії з 1008 |
| О5.2 два шлюзи | `gateway.py`: група Kafka = ім'я шлюзу | дослід 2 |
| О5.3 стрічка | `GET /v1/me/notifications?after=`, `/head`; позиції під блокуванням `notification_head` | дослід 2: після зупинки шлюзу клієнт добирає пропущене без пропусків і дублікатів |
| О5.4 клієнт сповіщень | `web/client/live.js` | буфер → стрічка до голови → буфер; дублікати за позицією відкидаються |
| О6.1 запланована зміна | `migrations/008`, `budget._add_daily_spend`, `backfill.py`, прапорець `DAILY_LIMIT_ENFORCED` | дослід 3 |
| О6.2 сумісність | `web/compat/client-v1.json`; поле `daily_limit_minor` необов'язкове | таблиця сумісності нижче |
| О6.3 плавна зупинка | `serve.py`, `gateway.py`, `background.py` | після SIGTERM `/ready` – 503, розпочаті запити завершуються, шлюз закриває з 1012, worker комітить і зупиняється |
| О6.4 поступове оновлення | `web/tools/rolling-update.sh`, `tools/workload/c29_load.py` | дослід 4 |
| Д2.4 If-Match | `services/campaigns.update` | без заголовка – 428, застаріла версія – 412, `ETag` = версія |
| Д2.5 повторне скасування | `services/campaigns.cancel` | повтор повертає `cancelled` без зміни версії |
| Д4.1 CloudEvents | `services/events.py` | `specversion`, `id`, `source`, `type`, `subject`, `time`, `data` |
| Д4.2 AsyncAPI | `web/asyncapi.yaml` (3.0) | `npx @asyncapi/cli validate web/asyncapi.yaml` |
| Д5.5 контрольні сигнали | `gateway.heartbeat` | `{"type":"ping"}` кожні 20 с |

Сумісність версій (О6.2): клієнт v1 не знає `daily_limit_minor` – сервер N+1 приймає запити без нього й повертає поле зайвим (клієнт його пропускає); схема 008 лише додає колонку й таблицю, тому сервер N працює з нею. Порядок: міграція 008 → сервери N+1 (пишуть `daily_spend` завжди) → `backfill` і перевірка → `DAILY_LIMIT_ENFORCED=on`. Межа повернення: до вмикання прапорця – будь-яка версія сервера; після – вимкнути прапорець, далі можна повертати попередній образ. Стару колонку не видаляємо – нічого не перейменовано.

### Частина DPC

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О1.1 черга | `services/clicks.py`, `click_request` | 202 одразу, `GET /v1/clicks/{id}` до кінцевого стану; `rejected` – правило (бюджет, шахрайство), `failed` – помилка |
| О1.2 обмежена черга | `asyncio.Queue(maxsize=QUEUE_CAPACITY)` | повна черга – 429 + `Retry-After` одразу; обробник спить у `await queue.get()` (умовна змінна всередині черги); дослід 5 |
| О1.3 обробники | `WORKERS` задач asyncio | повільний виклик `fraud.check` – `await asyncio.sleep`, приймання не блокує |
| О1.4 критична секція | `repositories/budget.py`, тестова кампанія `test-race` | дослід 6: без синхронізації бюджет перевищено |
| О1.5 метрики | `metrics.py` (`time.monotonic`) | `/metrics`: `queue_length`, `in_flight`, `rejected`, p50/p95/p99 очікування, обробки, доставки (останні 2000) |
| Д1.4 зупинка з повною чергою | `serve.py` | SIGTERM: нові – 503, усі прийняті завершуються, журнал `drain.started`/`drain.done` |
| О2.1 паралельний розрахунок | `services/compute.py` | `POST /v1/compute`; проміжок ділиться на `workers` суміжних частин без пропусків; похибка < 1e-6 для 1, 2, 4 процесів |
| О2.2 точність | `method`: midpoint, trapezoid, simpson | дослід 7 |
| О2.3 прискорення | `pool_start_s` і `wall_s` окремо | дослід 8, `dpc/tools/bench_table.py`, профіль `py-spy` |
| О2.4 спільна сума | `mode`: none, lock, local | дослід 7: `none` втрачає оновлення |
| Д2.5 гістограма | `services/histogram.py` | `GET /v1/histogram?workers=1` і `=4` однакові |
| Д2.6 скасування | `async: true`, `DELETE /v1/compute/{id}` | `active_parts` → 0 за 0,1 с |
| О3.1 Ray | `ray_tasks.py`, `EXECUTION=ray` | бюджет змінює лише приймач ефектів, ключ ефекту `click_id` однаковий у повторах |
| О3.2 ліміт задач | `IN_FLIGHT_LIMIT` споживачів черги | решта чекає в черзі ЛР1 |
| О3.3 приймач | `services/effects.py`, `click_effect` | одна транзакція: блокування ключа, правило списання, рішення; повтор повертає збережене |
| О3.4 відмова | `fault("after_effect_before_ack")` | розділ 8 |
| Д3.3 ідемпотентність API | `services/clicks.submit` | те саме тіло – той самий запит; інше – 409; одночасні дублікати – один запис (UNIQUE) |
| О4.1 дані | `dpc/tools/generator/history.json`, `columns_c29.py` | 200 000 рядків, гарячий сайт `s-news` 39,8 % |
| О4.2 звіт | `dpc/spark/jobs/report.py` | JOIN із `sites` + GROUP BY (campaign_id, site): покази, кліки, витрати, CTR |
| О4.3 еталон | `services/reports.reference` (pyarrow, без Spark) | `python3 dpc/tools/compare.py report` |
| О4.4 план і перекіс | `_plan.txt` у теці запуску; `SPARK_AQE`, `REPORT_SALT` | дослід 9 |
| О4.5 втрата виконавця | 2 Spark workers | розділ 8 |
| Д4.3 атомарна публікація | `report.publish` | нова тека + `os.replace` файла-покажчика |
| О5.1 події й дублікати | `impressions.json`: сценарії normal, late, duplicates, boundary, sdk | `dropDuplicatesWithinWatermark(event_id)` |
| О5.2 вікна | `stream.py`: вікно 10 хв, водяний знак 20 хв, режим append | `/v1/panel` – лише фіналізовані вікна; останні вікна фіналізує подія `tick` (+45 хв) |
| О5.3 запізнення | `WATERMARK_MINUTES` | дослід 10 |
| О5.4 контрольна точка | `/data/checkpoints/stream`, upsert за (campaign_id, window_start) | розділ 8 |
| О5.5 пакетна перевірка | `services/panel.batch_windows` | `python3 dpc/tools/compare.py panel` |
| О6.1 роль | `dpc/coordinator/main.py`: оренда 5 с, транзакція etcd `CREATE == 0` | `GET /v1/coordinator`, `uv run dpc/tools/etcd_watch.py` |
| О6.2 покоління на ресурсі | `services/coordination.py`, `role_generation`, `pace_history` | перевірка покоління в тій самій транзакції, що й зміна темпу та запис історії |
| О6.3 старий власник | `docker compose pause` | дослід 11, `GET /v1/history/check` |

## 7. Досліди

Числа нижче – локальний запуск тих самих процесів без Docker (4 ядра); на стенді Compose їх повторюють тими самими командами.

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 1 | О2.1: 1000 одночасних кліків через app-a і app-b, бюджет на 300 | `uv run --python 3.14 tools/workload/run.py tools/workload/c29_race.py --base a=http://localhost:8001 --base b=http://localhost:8002 --runs 1000 --rate 1000 --concurrency 50 --out runs/race` | 300 × 201, 700 × 409; `spent_minor` = `budget_minor` = 15 000, сума списань 15 000 |
| 2 | О5.2/О5.3: два клієнти alice на різних шлюзах, зупинка шлюзу | клієнт у двох вкладках; `docker compose stop gateway-a`; клік | обидва отримують позицію; вкладка зі шлюзу a перепідключається до b і добирає стрічку |
| 3 | О6.1: денний ліміт | `docker compose run --rm app-a python -m app.backfill` → `OK`; `DAILY_LIMIT_ENFORCED=on` у `.env`; `docker compose up -d app-a app-b` | ліміт 120 коп., ціна 50: 201, 201, 409 `daily-limit-reached`; кампанія без ліміту: 4 × 201 |
| 4 | О6.4: оновлення під навантаженням | термінал 1: `uv run --python 3.14 tools/workload/run.py tools/workload/c29_load.py --base api=http://localhost:8080 --duration 90 --rate 10 --concurrency 10 --out runs/update`; термінал 2: `sh web/tools/rolling-update.sh` | частка відповідей не 2xx/409 у `runs/update/summary.json` (поріг 0,5 %) |
| 5 | О1.2: повна черга (місткість 50, 4 обробники, 60 паралельних клієнтів, ~5 с) | термінал 1: `python3 dpc/tools/load.py http://localhost:8000/v1/clicks dpc/tools/click-body.json --requests 3000 --concurrency 60`; термінал 2: `python3 dpc/tools/load.py http://localhost:8000/health --method GET --requests 300 --concurrency 10` | 125 × 202, 2875 × 429 (`Retry-After: 1`); `/health` за журналом сервера p50 2,7 мс, p95 3,6 мс (клієнт на тій самій машині бачив p95 ~130 мс через власне навантаження) |
| 6 | О1.4: без синхронізації (`test-race`, бюджет 1000 = 100 кліків по 10) | `RESOURCE_MODE=unprotected`, `WORKERS=8`, 300 кліків `campaign_id: test-race` | unprotected: 135 списань, `spent_minor` 1000 ≠ сума 1350, `invariant_ok: false`; locked: рівно 100, `invariant_ok: true` |
| 7 | О2.2/О2.4: точність і режими суми | `POST /v1/compute` з `n=1000`, `method`; `n=2·10⁶`, `workers=4`, `mode` | похибка: midpoint 5,4e-7, trapezoid 1,1e-6, simpson 5,8e-14; `mode=none` – 1,34e-2 (втрачені оновлення), `lock` і `local` – 1,3e-13 |
| 8 | О2.3: прискорення, `n=10⁸`, midpoint | 3 запуски для `workers` 1, 2, 4 → `dpc/tools/bench_table.py runs.csv` | T₁ 1,34 с, T₂ 0,70 с, T₄ 0,53 с (S₄ ≈ 2,5); запуск пулу 0,6–1,2 с вимірюється окремо |
| 9 | О4.4: перекіс | `SPARK_AQE=on` / `SPARK_AQE=off REPORT_SALT=8`; `uv run dpc/tools/spark_stages.py` | у `_plan.txt` – `Exchange hashpartitioning(site)`, часткова агрегація `HashAggregate`; без AQE одна задача з `s-news` найдовша |
| 10 | О5.3: допустиме запізнення | сценарій `sdk` (7222 події, 1411 запізнілих на 1–15 хв, 393 дублікати), `MAX_OFFSETS_PER_TRIGGER=500`, `WATERMARK_MINUTES=20` і `=5` | 20 хв: прийнято 7222 з 7222, панель = пакетний розрахунок (36 вікон, 0 розбіжностей); 5 хв: відкинуто 26 подій (0,36 %), 13 значень вікон менші за пакетні. Затримка результату: вікно фіналізується, коли водяний знак (найпізніший час події − запізнення) пройде його кінець, тож 20 хв = на 15 хв пізніше, ніж 5 хв |
| 11 | О6.3: пауза власника | `docker compose pause coordinator-b; sleep 9; docker compose unpause coordinator-b` | новий власник з поколінням 4; запис старого покоління 2 відхилено `stale-generation`; `history/check` → `ok: true`. З `FENCING=off`: `stale_accepted: 1`, `ok: false` |

Звіт Spark проти еталона: `python3 dpc/tools/compare.py report` – 4000 груп, 0 розбіжностей.

## 8. Межі гарантій і керовані відмови

Відмови ввімкнено (`FAULTS=on`). Увімкнути: `docker compose exec <сервіс> touch /faults/<місце>`; процес бере файл, пише `fault.hit` і падає, Compose перезапускає його (`restart: unless-stopped`). Файл діє один раз.

| Місце | Сервіс | Перевірка |
|---|---|---|
| `after_commit_before_response` | app-a | клік через :8001 рветься; повтор із тим самим ключем через :8002 – 201 з тим самим тілом, списання одне |
| `publisher_before_send` | publisher | після перезапуску подія йде з тим самим `id`; шлюз і клієнт отримують її один раз |
| `after_external_before_commit` | worker | `GET :8090/effects?key=<op>` – рівно один ефект, операція `succeeded` після перезапуску |
| `after_effect_before_ack` | ray-worker | Ray повторює задачу, у журналі api `effect.repeat`; клік `done`, списання одне, `invariant_ok: true` |
| втрата виконавця Spark | `docker compose kill spark-worker-1` під час звіту | звіт завершується на spark-worker-2, `compare.py report` – 0 розбіжностей |
| падіння потоку | `docker compose kill stream && docker compose up -d stream` (`MAX_OFFSETS_PER_TRIGGER=300`) | убито після 10 мікропакетів (6 вікон записано); після перезапуску продовжив з контрольної точки, `compare.py panel` – 36 вікон, 0 розбіжностей |
| пауза координатора | дослід 11 | старе покоління відхиляє ресурс, а не координатор |

Межі: черга DPC у пам'яті – після аварії api незавершені запити позначаються `failed` («api restarted»), сама черга не відновлюється (методичка цього не вимагає). Ідемпотентність Web зберігає лише успішні відповіді: відмови 404/409 не змінюють стан і рахуються заново. Порядок подій гарантовано в межах однієї кампанії (ключ повідомлення). Гарантії доставки в Kafka – «щонайменше один раз», дублікати відкидають `processed_message` і позиції стрічки. Досліди підтверджують властивості лише для наведених запусків і параметрів.

## 9. Внесок учасників

| Учасник | Зона відповідальності (пункти й досліди) |
|---|---|
| Гупал Даніїл, ІТІНФ-23-2 | частина Web (ЛР1–ЛР6: модель і схема, контракт OpenAPI, списання й ідемпотентність, вхід і доступ, довгі операції й outbox, сповіщення WebSocket, планова зміна й оновлення), клієнт `web/client`, nginx, Compose, спільне правило списання `shared/c29_shared/budget.py`; досліди 1–4 |
| Шепель Микита, ІТІНФ-23-2 | частина DPC за звітом перевірки: швидкий `/health` під навантаженням (`dpc/api/app/middleware.py`, О1.2), журнал відмов із процесів Ray (`jsonlog.py`, О3.3–О3.4), задачі Ray лише на `ray-worker` (О3.1) |
| Варвашевич Владислава, ІТІНФ-23-2 | частина DPC (ЛР1–ЛР6: черга й обробники, паралельний розрахунок, Ray і приймач ефектів, звіт Spark, потік і водяний знак, координатор etcd з fencing), генератори даних, метрики; досліди 5–11 |

### Використані бібліотеки

| Бібліотека | Для чого | Де |
|---|---|---|
| FastAPI, Uvicorn | HTTP-маршрути, WebSocket, перевірка тіл | `web/server/app`, `dpc/api/app` |
| Pydantic + datamodel-code-generator | моделі з OpenAPI для обох частин | `shared/c29_shared`, `tools/gen-contracts.sh` |
| psycopg 3 | PostgreSQL, пул з'єднань, транзакції | `repositories/` |
| aiokafka | publisher, worker, шлюзи, пакетна панель | `broker.py`, `services/panel.py` |
| httpx | рекламна мережа, Ray-задачі, spark-runner, etcd | `services/publishing.py`, `ray_tasks.py` |
| Ray 2.59 | розподілена обробка кліків | `ray_tasks.py` |
| PySpark 4.2 | звіт і потік | `dpc/spark/jobs` |
| NumPy, pyarrow | розрахунок ЛР2, гістограма, еталон звіту | `services/compute.py`, `histogram.py`, `reports.py` |
