-- Additive, backward-compatible queue fields; legacy producers may still only
-- insert farm_id. The scaled worker retains leases until completion.
ALTER TABLE farm_refresh_queue
    ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS priority SMALLINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS lease_until TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS lease_token TEXT,
    ADD COLUMN IF NOT EXISTS batch_misses SMALLINT NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS farm_refresh_due_idx
    ON farm_refresh_queue (requested_at, priority DESC, created_at);

-- A single conservative request budget shared by the collector and Goblin Bot.
CREATE TABLE IF NOT EXISTS sfl_api_budget (
    scope TEXT PRIMARY KEY,
    next_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Cross-process waiting tickets expire automatically if a sender dies.
CREATE TABLE IF NOT EXISTS sfl_api_waiter (
    ticket TEXT PRIMARY KEY,
    priority SMALLINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at TIMESTAMPTZ NOT NULL
);
-- No farm IDs, API keys, bodies or URLs are retained in counters.
CREATE TABLE IF NOT EXISTS sfl_api_usage_minute (
    minute TIMESTAMPTZ NOT NULL,
    service TEXT NOT NULL,
    operation TEXT NOT NULL,
    status INTEGER NOT NULL,
    requests BIGINT NOT NULL DEFAULT 0,
    elapsed_ms BIGINT NOT NULL DEFAULT 0,
    waited_ms BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (minute, service, operation, status)
);
