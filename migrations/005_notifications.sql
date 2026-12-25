-- ЛР5 (Web O5.1-O5.3): the notification feed of a user and one-time WebSocket tickets.

-- Feed position per user: incremented under the row lock, so positions of one user are
-- assigned in commit order and a reader never misses a row committed later with a lower one.
CREATE TABLE notification_head (
    user_id  text PRIMARY KEY REFERENCES app_user (id),
    last_seq bigint NOT NULL DEFAULT 0
);

CREATE TABLE notification (
    user_id    text NOT NULL REFERENCES app_user (id),
    seq        bigint NOT NULL,
    type       text NOT NULL,
    payload    jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, seq)
);

CREATE TABLE ws_ticket (
    ticket_hash text PRIMARY KEY,
    user_id     text NOT NULL REFERENCES app_user (id),
    session_id  text NOT NULL REFERENCES user_session (id) ON DELETE CASCADE,
    expires_at  timestamptz NOT NULL,
    used_at     timestamptz
);
