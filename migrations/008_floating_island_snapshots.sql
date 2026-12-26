CREATE TABLE IF NOT EXISTS floating_island_snapshots (
    taken_at       TIMESTAMPTZ PRIMARY KEY,
    schedule       JSONB       NOT NULL,
    shop           JSONB,
    schedule_votes INTEGER     NOT NULL,
    shop_votes     INTEGER     NOT NULL,
    farms_seen     INTEGER     NOT NULL
);
