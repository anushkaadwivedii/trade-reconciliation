CREATE SCHEMA IF NOT EXISTS reconflow;
CREATE TABLE reconflow.events (
    ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    event_id uuid PRIMARY KEY,
    source text NOT NULL,
    source_sequence bigint NOT NULL CHECK (source_sequence > 0),
    trade_ref text NOT NULL,
    version integer NOT NULL CHECK (version > 0),
    price numeric(18,8) NOT NULL CHECK (price > 0),
    payload jsonb NOT NULL,
    status text NOT NULL,
    UNIQUE (source, source_sequence)
);
CREATE INDEX events_trade_ref ON reconflow.events(trade_ref);
CREATE TABLE reconflow.watermarks (source text PRIMARY KEY, event_time timestamptz NOT NULL);
CREATE TABLE reconflow.breaks (
    break_id uuid PRIMARY KEY, issue_key text NOT NULL, episode integer NOT NULL,
    trade_ref text NOT NULL, source text NOT NULL, type text NOT NULL, details text NOT NULL,
    status text NOT NULL CHECK(status IN ('Open','AutoResolved','Acknowledged')),
    detected_at timestamptz NOT NULL, resolved_at timestamptz,
    UNIQUE(issue_key, episode)
);
CREATE TABLE reconflow.positions (
    account text NOT NULL, symbol text NOT NULL, currency text NOT NULL, payload jsonb NOT NULL,
    PRIMARY KEY(account,symbol,currency)
);
CREATE TABLE reconflow.input_log (
    ordinal bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    input_id text NOT NULL UNIQUE, payload jsonb NOT NULL, event_time timestamptz NOT NULL
);
CREATE TABLE reconflow.acknowledgments (
    break_id uuid PRIMARY KEY REFERENCES reconflow.breaks, note text NOT NULL, acknowledged_at timestamptz NOT NULL
);
