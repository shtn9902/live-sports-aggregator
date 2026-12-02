-- Idempotent initial schema for live-sports-aggregator.

CREATE TABLE IF NOT EXISTS matches (
    id TEXT PRIMARY KEY,
    default_status TEXT NOT NULL DEFAULT 'scheduled',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS provider_matches (
    provider TEXT NOT NULL,
    provider_match_id TEXT NOT NULL,
    match_id TEXT NOT NULL REFERENCES matches(id) ON DELETE CASCADE,
    PRIMARY KEY (provider, provider_match_id)
);

CREATE TABLE IF NOT EXISTS processed_deliveries (
    provider TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (provider, delivery_id)
);

CREATE TABLE IF NOT EXISTS provider_snapshots (
    provider TEXT NOT NULL,
    match_id TEXT NOT NULL REFERENCES matches(id) ON DELETE CASCADE,
    sequence BIGINT NOT NULL,
    revision INT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('scheduled', 'live', 'innings_break', 'completed', 'abandoned')),
    innings INT NOT NULL,
    runs INT NOT NULL,
    wickets INT NOT NULL,
    overs TEXT NOT NULL,
    occurred_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (provider, match_id)
);

CREATE TABLE IF NOT EXISTS provider_commentary (
    provider TEXT NOT NULL,
    match_id TEXT NOT NULL REFERENCES matches(id) ON DELETE CASCADE,
    ball_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    revision INT NOT NULL,
    innings INT NOT NULL,
    over_num INT NOT NULL,
    ball_num INT NOT NULL,
    text TEXT NOT NULL,
    occurred_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (provider, match_id, ball_id)
);

CREATE INDEX IF NOT EXISTS idx_provider_commentary_seq
    ON provider_commentary (provider, match_id, sequence ASC, ball_id ASC);

-- Seed canonical match and provider mappings.
INSERT INTO matches (id, default_status)
VALUES ('match-1001', 'scheduled')
ON CONFLICT (id) DO NOTHING;

INSERT INTO provider_matches (provider, provider_match_id, match_id)
VALUES
    ('provider-a', 'a-match-1001', 'match-1001'),
    ('provider-b', 'b-match-1001', 'match-1001')
ON CONFLICT (provider, provider_match_id) DO NOTHING;
