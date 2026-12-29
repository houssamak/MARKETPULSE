\getenv marketpulse_user MARKETPULSE_DB_USER
\getenv superset_user SUPERSET_DB_USER
\connect marketpulse
SET ROLE :"marketpulse_user";

-- Operational event ledger, separate from reconciled daily batch aggregates.
CREATE TABLE IF NOT EXISTS marketpulse.realtime_bars (
    kafka_topic text NOT NULL,
    kafka_partition integer NOT NULL CHECK (kafka_partition >= 0),
    kafka_offset bigint NOT NULL CHECK (kafka_offset >= 0),
    event_id text NOT NULL,
    provider text NOT NULL,
    feed text NOT NULL,
    acquisition_mode text NOT NULL,
    event_type text NOT NULL,
    received_at timestamptz NOT NULL,
    symbol text,
    market_at timestamptz,
    open double precision,
    high double precision,
    low double precision,
    close double precision,
    volume bigint,
    trade_count bigint,
    vwap double precision,
    validation_status text NOT NULL CHECK (validation_status IN ('valid', 'invalid')),
    validation_errors text[] NOT NULL,
    raw_payload text NOT NULL,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);
CREATE INDEX IF NOT EXISTS realtime_bars_market_idx ON marketpulse.realtime_bars(symbol, market_at DESC);
CREATE INDEX IF NOT EXISTS realtime_bars_received_idx ON marketpulse.realtime_bars(received_at DESC);
GRANT SELECT ON marketpulse.realtime_bars TO :"superset_user";
