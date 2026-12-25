-- Web ЛР6 (O6.1), step 1 "expand": the daily spend limit next to the total budget.
-- The column is nullable: existing campaigns have no daily limit and keep the old rule,
-- and the previous server version, which does not know the column, keeps working.
ALTER TABLE campaign ADD COLUMN daily_limit_minor bigint CHECK (daily_limit_minor > 0);

-- Spend per campaign and local day of the advertiser (filled by new code and the backfill).
CREATE TABLE daily_spend (
    campaign_id text NOT NULL REFERENCES campaign (id),
    day         date NOT NULL,
    spent_minor bigint NOT NULL DEFAULT 0 CHECK (spent_minor >= 0),
    PRIMARY KEY (campaign_id, day)
);
