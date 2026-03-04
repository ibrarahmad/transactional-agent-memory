-- =============================================================================
-- Transactional Agent Memory: Schema Definition
-- Compatible with PostgreSQL 14+
-- Vector extension required only for the embedding column and HNSW index.
-- All other components work with stock PostgreSQL.
-- Paper: "Transactional Agent Memory: A Database-Native Architecture for
--         Strict Consistency and Deterministic Conflict Resolution"
--         IEEE Access 2025, Ibrar Ahmed
-- Code:  https://github.com/ibrarahmad/transactional-agent-memory
-- =============================================================================

-- Requires community vector extension for the embedding column.
-- CREATE EXTENSION IF NOT EXISTS vector;

-- ---------------------------------------------------------------------------
-- Monotonic application sequence: logical clock for version ordering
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
    payload         JSONB,
    payload_text    TEXT,
    -- embedding   vector(768),     -- Uncomment when vector extension is installed
    commit_seq_no   BIGINT           NOT NULL
                        DEFAULT nextval('agent_memory_seq'),
    wal_lsn         PG_LSN,          -- Actual WAL position; set by AFTER trigger
    logical_ts      TIMESTAMPTZ      NOT NULL
                        DEFAULT transaction_timestamp(),
    updated_at      TIMESTAMPTZ      NOT NULL
                        DEFAULT clock_timestamp()
);

-- One current value per (agent, key)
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
    seq             BIGINT           NOT NULL,
    wal_lsn         PG_LSN,
    logical_ts      TIMESTAMPTZ      NOT NULL,
    evidence_ids    BIGINT[]         NOT NULL DEFAULT '{}',
    digest          BYTEA            NOT NULL,
    op              CHAR(1)          NOT NULL CHECK (op IN ('I','U'))
);

-- ---------------------------------------------------------------------------
-- Indexes
-- ---------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_am_agent_key
    ON agent_memory (agent_id, key);

CREATE INDEX IF NOT EXISTS idx_am_seq
    ON agent_memory (commit_seq_no);

CREATE INDEX IF NOT EXISTS idx_am_logical_ts
    ON agent_memory (logical_ts);

CREATE INDEX IF NOT EXISTS idx_amt_memory_id_seq
    ON agent_memory_timeline (memory_id, seq DESC);

CREATE INDEX IF NOT EXISTS idx_amt_logical_ts
    ON agent_memory_timeline (logical_ts);

CREATE INDEX IF NOT EXISTS idx_amt_evidence_ids
    ON agent_memory_timeline USING GIN (evidence_ids);

-- Optional HNSW vector index (requires community vector extension)
-- CREATE INDEX IF NOT EXISTS idx_am_embedding_hnsw
--     ON agent_memory USING hnsw (embedding vector_cosine_ops)
--     WITH (m = 16, ef_construction = 64);
