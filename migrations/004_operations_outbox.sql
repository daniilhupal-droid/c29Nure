-- ЛР4 (Web O4.1-O4.3): long operations, transactional outbox, processed messages.

CREATE TABLE operation (
    id          text PRIMARY KEY,
    user_id     text NOT NULL REFERENCES app_user (id),
    campaign_id text NOT NULL REFERENCES campaign (id),
    kind        text NOT NULL CHECK (kind IN ('publication')),
    status      text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
    version     integer NOT NULL DEFAULT 1,
    result      jsonb,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- Events written in the same transaction as the change; the publisher sends them to Kafka.
CREATE TABLE outbox (
    id           text PRIMARY KEY,           -- event id, the same on every resend
    topic        text NOT NULL,
    key          text NOT NULL,              -- message key = entity id: order per entity
    payload      jsonb NOT NULL,             -- CloudEvents 1.0 envelope
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX outbox_pending ON outbox (created_at) WHERE published_at IS NULL;

-- Pair "handler, event": a repeated delivery of the same event is skipped by this handler.
CREATE TABLE processed_message (
    handler      text NOT NULL,
    event_id     text NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (handler, event_id)
);
