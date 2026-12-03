CREATE TABLE reconflow.latency_samples (
    input_id text PRIMARY KEY,
    milliseconds double precision NOT NULL CHECK(milliseconds >= 0),
    recorded_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
);
