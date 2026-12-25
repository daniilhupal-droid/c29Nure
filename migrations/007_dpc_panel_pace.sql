-- DPC ЛР5: finalized 10-minute windows of the impressions stream.
CREATE TABLE panel_window (
    campaign_id  text NOT NULL,
    window_start timestamptz NOT NULL,
    window_end   timestamptz NOT NULL,
    impressions  bigint NOT NULL,
    clicks       bigint NOT NULL,
    batch_id     bigint NOT NULL,
    written_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (campaign_id, window_start)
);

-- DPC ЛР6: the protected record (impression pace of a campaign) and fencing generations.
CREATE TABLE campaign_pace (
    campaign_id          text PRIMARY KEY,
    impressions_per_hour bigint NOT NULL CHECK (impressions_per_hour >= 0),
    generation           bigint NOT NULL,
    updated_at           timestamptz NOT NULL DEFAULT now()
);

-- Registered generations of the "spend pace regulator" role (etcd create_revision).
CREATE TABLE role_generation (
    generation    bigint PRIMARY KEY,
    owner         text NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT now()
);

-- Every write attempt to the pace, accepted or rejected (GET /v1/history).
CREATE TABLE pace_history (
    id                   bigserial PRIMARY KEY,
    campaign_id          text NOT NULL,
    impressions_per_hour bigint NOT NULL,
    owner                text NOT NULL,
    generation           bigint NOT NULL,
    accepted             boolean NOT NULL,
    reason               text,
    at                   timestamptz NOT NULL DEFAULT now()
);
