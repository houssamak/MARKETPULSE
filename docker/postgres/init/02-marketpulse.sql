\getenv marketpulse_user MARKETPULSE_DB_USER
\getenv marketpulse_password MARKETPULSE_DB_PASSWORD
\getenv superset_user SUPERSET_DB_USER

SELECT format('CREATE ROLE %I LOGIN PASSWORD %L',
              :'marketpulse_user', :'marketpulse_password')
WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = :'marketpulse_user'
) \gexec

SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L',
              :'marketpulse_user', :'marketpulse_password') \gexec
SELECT format('GRANT CONNECT ON DATABASE marketpulse TO %I',
              :'marketpulse_user') \gexec
SELECT format('GRANT CONNECT ON DATABASE marketpulse TO %I',
              :'superset_user') \gexec

\connect marketpulse
CREATE SCHEMA IF NOT EXISTS marketpulse AUTHORIZATION :"marketpulse_user";
ALTER SCHEMA marketpulse OWNER TO :"marketpulse_user";
GRANT USAGE ON SCHEMA marketpulse TO :"superset_user";

SET ROLE :"marketpulse_user";

CREATE TABLE IF NOT EXISTS marketpulse.daily_summary (
    symbol text NOT NULL,
    session date NOT NULL,
    target_date date NOT NULL,
    closes_at timestamptz NOT NULL,
    open double precision NOT NULL,
    high double precision NOT NULL,
    low double precision NOT NULL,
    close double precision NOT NULL,
    volume bigint NOT NULL CHECK (volume >= 0),
    minutes bigint NOT NULL CHECK (minutes > 0),
    volatility double precision,
    finished boolean NOT NULL,
    providers text[] NOT NULL CHECK (cardinality(providers) > 0),
    source_feeds text[] NOT NULL CHECK (cardinality(source_feeds) > 0),
    acquisition_modes text[] NOT NULL CHECK (cardinality(acquisition_modes) > 0),
    data_origin text NOT NULL CHECK (data_origin = 'real'),
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (symbol, session)
);

CREATE TABLE IF NOT EXISTS marketpulse.volatility_predictions (
    symbol text NOT NULL,
    observation_date date NOT NULL,
    target_date date NOT NULL,
    model_id text NOT NULL,
    prediction double precision NOT NULL,
    computed_at timestamptz NOT NULL,
    provenance text NOT NULL CHECK (provenance = 'real'),
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (symbol, observation_date, target_date)
);

GRANT SELECT ON ALL TABLES IN SCHEMA marketpulse TO :"superset_user";
ALTER DEFAULT PRIVILEGES IN SCHEMA marketpulse
    GRANT SELECT ON TABLES TO :"superset_user";
