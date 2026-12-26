CREATE TABLE IF NOT EXISTS calendar_event_snapshots (
    taken_at   TIMESTAMPTZ PRIMARY KEY,
    events     JSONB       NOT NULL,
    votes      INTEGER     NOT NULL,
    farms_seen INTEGER     NOT NULL
);
