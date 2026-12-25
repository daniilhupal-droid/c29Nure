-- DPC ЛР1-ЛР3: partner-network clicks accepted into the queue and the effects of processing.

-- Request state (DPC O1.1): queued -> processing -> done | rejected | failed.
CREATE TABLE click_request (
    id               text PRIMARY KEY,
    click_id         text NOT NULL UNIQUE,
    campaign_id      text NOT NULL,
    cost_minor       bigint NOT NULL CHECK (cost_minor > 0),
    state            text NOT NULL DEFAULT 'queued'
                     CHECK (state IN ('queued', 'processing', 'done', 'rejected', 'failed')),
    reason           text,
    idempotency_key  text UNIQUE,
    request_hash     text,
    accepted_at      timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz
);

-- Effects (DPC O3.3): the effect key is click_id; a repeat returns the stored decision.
CREATE TABLE click_effect (
    click_id    text PRIMARY KEY,
    campaign_id text NOT NULL,
    decision    text NOT NULL CHECK (decision IN ('charged', 'rejected')),
    reason      text,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Separate test data for the unprotected mode (DPC O1.4): a copy of the budget rule
-- without the database constraint, so the violation can be seen and counted.
CREATE TABLE test_budget (
    campaign_id  text PRIMARY KEY,
    budget_minor bigint NOT NULL,
    spent_minor  bigint NOT NULL DEFAULT 0
);
CREATE TABLE test_charge (
    click_id     text PRIMARY KEY,
    campaign_id  text NOT NULL,
    amount_minor bigint NOT NULL
);
