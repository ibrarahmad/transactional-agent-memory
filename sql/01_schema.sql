-- =============================================================================
-- Transactional Agent Memory: Schema Definition
-- Compatible with PostgreSQL 14+
-- Vector extension required only for the embedding column and HNSW index.
-- All other components work with stock PostgreSQL.
-- =============================================================================

-- Optional: create a dedicated schema
-- CREATE SCHEMA IF NOT EXISTS agent_mem;
-- SET search_path = agent_mem, public;

-- Requires community vector extension for the embedding column.
-- Comment out the embedding column if the extension is not available.
-- CREATE EXTENSION IF NOT EXISTS vector;

-- ---------------------------------------------------------------------------
-- Monotonic application sequence: provides logical clock for version ordering
-- ---------------------------------------------------------------------------
CREATE SEQUENCE IF NOT EXISTS agent_memory_seq
    START WITH 1
    INCREMENT BY 1
    NO CYCLE;

-- ---------------------------------------------------------------------------
-- Primary memory table
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_memory (
    id              BIGSERIAL        PRIMARY KEY,
    agent_id        TEXT             NOT NULL,
    key             TEXT             NOT NULL,
    payload         JSONB,                          -- structured facts
    payload_text    TEXT,                           -- free-form content (alt.)
    embedding       vector(768),                    -- optional: requires extension
    commit_seq_no   BIGINT           NOT NULL       -- application logical clock
                        DEFAULT nextval('agent_memory_seq'),
    wal_lsn         PG_LSN,                         -- WAL position at commit (set by trigger)
    logical_ts      TIMESTAMPTZ      NOT NULL        -- transaction start time
                        DEFAULT transaction_timestamp(),
    updated_at      TIMESTAMPTZ      NOT NULL
                        DEFAULT clock_timestamp()   -- wall-clock time of last write
);

-- Unique constraint: one current value per (agent, key)
ALTER TABLE agent_memory
    DROP CONSTRAINT IF EXISTS uq_agent_memory_agent_key;
ALTER TABLE agent_memory
    ADD CONSTRAINT uq_agent_memory_agent_key UNIQUE (agent_id, key);

-- ---------------------------------------------------------------------------
-- Versioned knowledge timeline (append-only audit log)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_memory_timeline (
    id              BIGSERIAL        PRIMARY KEY,
    memory_id       BIGINT           NOT NULL
                        REFERENCES agent_memory(id) ON DELETE CASCADE,
    seq             BIGINT           NOT NULL,       -- commit_seq_no at this write
    wal_lsn         PG_LSN,                         -- WAL position from trigger
    logical_ts      TIMESTAMPTZ      NOT NULL,       -- transaction start timestamp
    evidence_ids    BIGINT[]         NOT NULL        -- caller-supplied input IDs
                        DEFAULT '{}',
    digest          BYTEA            NOT NULL,       -- SHA-256 of committed payload
    op              CHAR(1)          NOT NULL        -- 'I'nsert or 'U'pdate
                        CHECK (op IN ('I','U'))
);

-- ---------------------------------------------------------------------------
-- Indexes
-- ---------------------------------------------------------------------------
-- Point lookups by agent and key
CREATE INDEX IF NOT EXISTS idx_am_agent_key
    ON agent_memory (agent_id, key);

-- Chronological scans and time-travel queries
CREATE INDEX IF NOT EXISTS idx_am_seq
    ON agent_memory (commit_seq_no);

CREATE INDEX IF NOT EXISTS idx_am_logical_ts
    ON agent_memory (logical_ts);

-- Timeline lookups
CREATE INDEX IF NOT EXISTS idx_amt_memory_id_seq
    ON agent_memory_timeline (memory_id, seq DESC);

CREATE INDEX IF NOT EXISTS idx_amt_logical_ts
    ON agent_memory_timeline (logical_ts);

-- Optional: GIN index on evidence_ids array for audit queries
CREATE INDEX IF NOT EXISTS idx_amt_evidence_ids
    ON agent_memory_timeline USING GIN (evidence_ids);

-- Optional HNSW vector index (requires community vector extension)
-- CREATE INDEX IF NOT EXISTS idx_am_embedding_hnsw
--     ON agent_memory USING hnsw (embedding vector_cosine_ops)
--     WITH (m = 16, ef_construction = 64);

-- IVFFlat alternative for large corpora (>5M rows)
-- CREATE INDEX IF NOT EXISTS idx_am_embedding_ivf
--     ON agent_memory USING ivfflat (embedding vector_cosine_ops)
--     WITH (lists = 200);
