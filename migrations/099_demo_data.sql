-- Demo data for the client, the experiments and the teacher's check (both parts).
-- c-demo / c-scarce / c-draft / c-cancel / c-pause: examples of web/openapi.yaml and checks.yaml;
-- c-dpc: the resource of dpc/checks (resource.path); c-load: the load of the rolling update.
-- Logins / passwords: alice / alice-pass, bob / bob-pass (role user), moderator / moderator-pass (staff).
INSERT INTO app_user (id, login, password_hash, role, tz) VALUES
    ('u-alice', 'alice', 'pbkdf2_sha256$200000$96c1bf8c5449532d28a0b9c4$3248771e2daf6ef1748e1fb9c4ed8433d983d4210ee86bff91bdd627fd84fcf0', 'user', 'Europe/Kyiv'),
    ('u-bob', 'bob', 'pbkdf2_sha256$200000$67911180f842dbe6e76be86b$9107163ae9b956f8d737b8c4f8262305be9d6d22f0d7a6e22f57dfc9442aa48e', 'user', 'Asia/Tbilisi'),
    ('u-moderator', 'moderator', 'pbkdf2_sha256$200000$da17ec73245456e3f0a1509e$07a170f8d6e40237e3908297700a4e08f70e636a0c7196ec233246858a1226d7', 'staff', 'Europe/Kyiv');

INSERT INTO notification_head (user_id) SELECT id FROM app_user;

INSERT INTO campaign (id, user_id, title, cpc_minor, status, created_at) VALUES
    ('c-demo',   'u-alice', 'Зимовий розпродаж',          50, 'active', '2026-12-01T10:00:00Z'),
    ('c-scarce', 'u-alice', 'Бюджет на 5 кліків (гонка)', 50, 'active', '2026-12-01T10:01:00Z'),
    ('c-draft',  'u-alice', 'Чернетка для публікації',    40, 'draft',  '2026-12-01T10:02:00Z'),
    ('c-bob',    'u-bob',   'Кампанія Боба',              30, 'active', '2026-12-01T10:03:00Z'),
    ('c-dpc',    'u-alice', 'Партнерська мережа (DPC)',   10, 'active', '2026-12-01T10:04:00Z'),
    ('c-cancel', 'u-alice', 'Чернетка для скасування',    40, 'draft',  '2026-12-01T10:05:00Z'),
    ('c-pause',  'u-alice', 'Кампанія для модератора',    40, 'active', '2026-12-01T10:06:00Z'),
    ('c-load',   'u-alice', 'Навантаження (ЛР6)',         10, 'active', '2026-12-01T10:07:00Z');

INSERT INTO campaign_budget (campaign_id, budget_minor) VALUES
    ('c-demo',   100000),
    ('c-scarce', 250),
    ('c-draft',  20000),
    ('c-bob',    30000),
    ('c-dpc',    100000000),
    ('c-cancel', 10000),
    ('c-pause',  10000),
    ('c-load',   10000000000);

-- DPC O1.4: separate test data for the experiment without synchronization (100 clicks of 10 kop.)
INSERT INTO test_budget (campaign_id, budget_minor) VALUES ('test-race', 1000);
