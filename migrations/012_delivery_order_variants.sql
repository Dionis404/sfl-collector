-- Exact open delivery baskets from the already downloaded nightly dump.
-- No player IDs, no new requests to the game. Existing reward-only archive is retained.
CREATE TABLE IF NOT EXISTS delivery_order_variants_daily (
    dump_date DATE NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    npc TEXT NOT NULL,
    reward_type TEXT NOT NULL CHECK (reward_type IN ('coins','flower')),
    basket_key TEXT NOT NULL,
    items JSONB NOT NULL,
    orders INTEGER NOT NULL CHECK (orders > 0),
    avg_reward NUMERIC NOT NULL,
    min_reward NUMERIC NOT NULL,
    max_reward NUMERIC NOT NULL,
    PRIMARY KEY (dump_date, npc, reward_type, basket_key)
);
CREATE INDEX IF NOT EXISTS idx_delivery_variants_kind_day ON delivery_order_variants_daily (reward_type, dump_date DESC);
