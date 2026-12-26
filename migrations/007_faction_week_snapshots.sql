CREATE TABLE IF NOT EXISTS faction_week_snapshots (
    week_start       DATE        NOT NULL,
    faction          TEXT        NOT NULL,
    taken_at         TIMESTAMPTZ NOT NULL,
    kitchen_requests JSONB,
    pet_requests     JSONB,
    collective_pet   JSONB,
    farms_seen       INTEGER     NOT NULL,
    PRIMARY KEY (week_start, faction, taken_at)
);
