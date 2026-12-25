-- ЛР2 (Web O2.1, O2.2): a charge per click and the idempotency keys of changing requests.

-- One row per charged click; the primary key on click_id is the "charged once" rule.
CREATE TABLE click_charge (
    click_id     text PRIMARY KEY,
    campaign_id  text NOT NULL REFERENCES campaign (id),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    channel      text NOT NULL CHECK (channel IN ('web', 'dpc')),
    charged_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX click_charge_campaign ON click_charge (campaign_id, charged_at);

-- Idempotency-Key of a user: the stored answer is returned for a repeat with the same body.
CREATE TABLE idempotency_key (
    user_id       text NOT NULL REFERENCES app_user (id),
    key           text NOT NULL CHECK (length(key) BETWEEN 1 AND 200),
    operation     text NOT NULL,
    request_hash  text NOT NULL,
    status        text NOT NULL CHECK (status IN ('in_progress', 'done')),
    response_code integer,
    response_body jsonb,
    location      text,
    created_at    timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL DEFAULT now() + interval '24 hours',
    PRIMARY KEY (user_id, key)
);
CREATE INDEX idempotency_key_expires ON idempotency_key (expires_at);
