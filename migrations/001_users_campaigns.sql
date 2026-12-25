-- ЛР1 (Web O1.2): users, campaigns and the shared budget of a campaign.
-- Money is kept in kopecks (bigint, *_minor) with the currency in a separate column.

CREATE TABLE app_user (
    id            text PRIMARY KEY,
    login         text NOT NULL UNIQUE,
    password_hash text NOT NULL,
    role          text NOT NULL CHECK (role IN ('user', 'staff')),
    tz            text NOT NULL DEFAULT 'Europe/Kyiv'  -- zone name; the daily limit (ЛР6) uses it
);

CREATE TABLE campaign (
    id         text PRIMARY KEY,
    user_id    text NOT NULL REFERENCES app_user (id),
    title      text NOT NULL CHECK (length(title) BETWEEN 1 AND 200),
    cpc_minor  bigint NOT NULL CHECK (cpc_minor > 0),
    currency   char(3) NOT NULL DEFAULT 'UAH',
    status     text NOT NULL DEFAULT 'draft'
               CHECK (status IN ('draft', 'active', 'paused', 'finished', 'cancelled')),
    version    integer NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now()
);
-- list with a cursor (O1.5): own campaigns, newest first, ties broken by id
CREATE INDEX campaign_user_created ON campaign (user_id, created_at DESC, id DESC);
CREATE INDEX campaign_created ON campaign (created_at DESC, id DESC);

-- The shared resource of both parts (C29 DPC card, section 6): Web and DPC charge clicks here.
CREATE TABLE campaign_budget (
    campaign_id  text PRIMARY KEY REFERENCES campaign (id),
    budget_minor bigint NOT NULL CHECK (budget_minor >= 0),
    spent_minor  bigint NOT NULL DEFAULT 0 CHECK (spent_minor >= 0),
    CONSTRAINT spent_within_budget CHECK (spent_minor <= budget_minor)
);
