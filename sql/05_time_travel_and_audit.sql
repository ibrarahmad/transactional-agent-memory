-- =============================================================================
-- Transactional Agent Memory: Time-Travel Reads and Audit Extraction
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Time-travel read: retrieve memory state at a given sequence number
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agent_memory_at_seq(
    p_aid    TEXT,
    p_key    TEXT,
    p_seq    BIGINT
)
RETURNS TABLE (
    payload       JSONB,
    payload_text  TEXT,
    seq           BIGINT,
    logical_ts    TIMESTAMPTZ,
    digest        BYTEA
)
LANGUAGE sql STABLE
AS $$
    SELECT m.payload, m.payload_text, t.seq, t.logical_ts, t.digest
      FROM agent_memory_timeline t
      JOIN agent_memory m ON t.memory_id = m.id
     WHERE m.agent_id = p_aid
       AND m.key      = p_key
       AND t.seq     <= p_seq
     ORDER BY t.seq DESC
     LIMIT 1;
$$;

-- ---------------------------------------------------------------------------
-- Time-travel read: retrieve state at or before a given timestamp.
-- Only considers writes committed BEFORE p_ts (begin-time semantics).
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agent_memory_at_time(
    p_aid    TEXT,
    p_key    TEXT,
    p_ts     TIMESTAMPTZ
)
RETURNS TABLE (
    payload       JSONB,
    payload_text  TEXT,
    seq           BIGINT,
    logical_ts    TIMESTAMPTZ,
    digest        BYTEA
)
LANGUAGE sql STABLE
AS $$
    SELECT m.payload, m.payload_text, t.seq, t.logical_ts, t.digest
      FROM agent_memory_timeline t
      JOIN agent_memory m ON t.memory_id = m.id
     WHERE m.agent_id   = p_aid
       AND m.key        = p_key
       AND t.logical_ts < p_ts      -- strictly before reading transaction start
     ORDER BY t.seq DESC
     LIMIT 1;
$$;

-- ---------------------------------------------------------------------------
-- Stale context detection helper
-- Returns reads from the session log where a newer committed version existed
-- BEFORE the reading transaction began (Definition from Section 5.1 of paper).
-- ---------------------------------------------------------------------------
-- Usage: call after populating a session_reads temp table with:
--   (agent_id, key, read_seq, read_tx_start TIMESTAMPTZ)
CREATE OR REPLACE FUNCTION detect_stale_reads(
    p_session_reads REFCURSOR DEFAULT NULL
)
RETURNS TABLE (
    agent_id      TEXT,
    key           TEXT,
    read_seq      BIGINT,
    max_prior_seq BIGINT,
    is_stale      BOOLEAN
)
LANGUAGE sql STABLE
AS $$
    -- Requires a materialized temp table: stale_check_input(agent_id, key, read_seq, tx_start)
    WITH prior_max AS (
        SELECT
            sr.agent_id,
            sr.key,
            sr.read_seq,
            sr.tx_start,
            MAX(t.seq) AS max_prior_seq
          FROM stale_check_input sr
          JOIN agent_memory      m  ON m.agent_id = sr.agent_id AND m.key = sr.key
          JOIN agent_memory_timeline t ON t.memory_id = m.id
         WHERE t.logical_ts < sr.tx_start   -- only writes committed before read began
         GROUP BY sr.agent_id, sr.key, sr.read_seq, sr.tx_start
    )
    SELECT
        agent_id,
        key,
        read_seq,
        max_prior_seq,
        (read_seq < max_prior_seq) AS is_stale
      FROM prior_max;
$$;

-- ---------------------------------------------------------------------------
-- Audit trace extraction: ordered writes for an agent in a time window
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agent_audit_trace(
    p_aid       TEXT,
    p_ts_start  TIMESTAMPTZ,
    p_ts_end    TIMESTAMPTZ
)
RETURNS TABLE (
    seq           BIGINT,
    key           TEXT,
    logical_ts    TIMESTAMPTZ,
    wal_lsn       PG_LSN,
    evidence_ids  BIGINT[],
    digest        BYTEA,
    op            CHAR(1)
)
LANGUAGE sql STABLE
AS $$
    SELECT
        t.seq,
        m.key,
        t.logical_ts,
        t.wal_lsn,
        t.evidence_ids,
        t.digest,
        t.op
      FROM agent_memory_timeline t
      JOIN agent_memory m ON t.memory_id = m.id
     WHERE m.agent_id    = p_aid
       AND t.logical_ts BETWEEN p_ts_start AND p_ts_end
     ORDER BY t.seq ASC;
$$;

-- ---------------------------------------------------------------------------
-- Integrity verification: check that stored digests match current payloads
-- Returns rows where the stored digest does not match recomputed value.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agent_memory_verify_integrity(
    p_aid TEXT DEFAULT NULL  -- NULL means check all agents
)
RETURNS TABLE (
    agent_id   TEXT,
    key        TEXT,
    seq        BIGINT,
    mismatch   BOOLEAN
)
LANGUAGE sql STABLE
AS $$
    SELECT
        m.agent_id,
        m.key,
        t.seq,
        (t.digest != agent_mem_payload_digest(m.payload, m.payload_text)) AS mismatch
      FROM agent_memory_timeline t
      JOIN agent_memory m ON t.memory_id = m.id
     WHERE (p_aid IS NULL OR m.agent_id = p_aid)
     ORDER BY m.agent_id, m.key, t.seq;
$$;
