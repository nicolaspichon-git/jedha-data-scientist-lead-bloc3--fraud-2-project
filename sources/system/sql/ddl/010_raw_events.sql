-- Raw zone. The payload exactly as received, one row per source line.
-- Block: B3.
-- Lot: B3-L1.
-- Competency: B32-C2.
-- Covers: B32-EC5-05.
--
-- The (batch_id, line_no) uniqueness carries insert idempotency: re-inserting a
-- batch that is already loaded cannot produce duplicates.

CREATE TABLE IF NOT EXISTS fd_raw_events (
    raw_id      bigserial   PRIMARY KEY,
    batch_id    uuid        NOT NULL,
    source      text        NOT NULL,
    line_no     integer     NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT now(),
    payload     jsonb       NOT NULL,
    UNIQUE (batch_id, line_no)
);

CREATE INDEX IF NOT EXISTS fd_raw_events_batch_idx ON fd_raw_events (batch_id);

-- The stream's resume point (B32-L1B): max(current_time) of the stream's rows,
-- read by sql/stream/resume_since.sql once per dag_ingest run. PARTIAL, on the
-- stream's source only: the 1.3 million historical rows carry no server_ms and
-- would make the index as large as the table for nothing. Its expression and
-- predicate must stay word for word those of the query (tests/test_resume.py).
CREATE INDEX IF NOT EXISTS fd_raw_events_stream_time_idx
    ON fd_raw_events (((payload ->> 'server_ms')::bigint))
    WHERE source = 'current-transactions';
