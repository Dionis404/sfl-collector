CREATE TABLE IF NOT EXISTS weather_forecast_snapshots (
    taken_at   TIMESTAMPTZ PRIMARY KEY,
    forecast   JSONB       NOT NULL,
    votes      INTEGER     NOT NULL,
    farms_seen INTEGER     NOT NULL
);
