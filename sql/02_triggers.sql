-- =============================================================================
-- Transactional Agent Memory: Audit Trigger
--
-- The trigger fires AFTER INSERT OR UPDATE on agent_memory.
-- It captures:
--   - pg_current_wal_lsn()  → actual WAL position at commit time (pg_lsn type)
--   - digest of committed payload (SHA-256 via pgcrypto, or encode/digest)
-- Both the memory row and the timeline row commit atomically in the same
-- transaction, so there is no window where one exists without the other.
-- =============================================================================

-- pgcrypto is part of the standard PostgreSQL contrib package.
-- If unavailable, use the fallback digest function below.
-- CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- ---------------------------------------------------------------------------
-- Helper: compute SHA-256 of the committed payload
-- Falls back gracefully if pgcrypto is not installed.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agent_mem_payload_digest(p_payload JSONB, p_text TEXT)
RETURNS BYTEA
LANGUAGE plpgsql IMMUTABLE CALLED ON NULL INPUT
AS $$
DECLARE
    raw TEXT;
BEGIN
    raw := COALESCE(p_payload::TEXT, p_text, '');
    -- Attempt pgcrypto SHA-256; fall back to md5 as bytea if unavailable.
    BEGIN
        RETURN digest(raw, 'sha256');
    EXCEPTION WHEN undefined_function THEN
        RETURN decode(md5(raw), 'hex');
    END;
END;
$$;

-- ---------------------------------------------------------------------------
-- Audit trigger function
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION trg_memory_audit_fn()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_wal_lsn    PG_LSN;
    v_digest     BYTEA;
    v_op         CHAR(1);
    v_evidence   BIGINT[];
BEGIN
    -- Capture actual WAL write position at this point in the commit sequence.
    -- pg_current_wal_lsn() is available in PostgreSQL 10+.
    v_wal_lsn := pg_current_wal_lsn();

    -- Compute cryptographic digest of the committed (arbitration-resolved) payload.
    v_digest := agent_mem_payload_digest(NEW.payload, NEW.payload_text);

    -- Determine operation type
    IF TG_OP = 'INSERT' THEN
        v_op := 'I';
    ELSE
        v_op := 'U';
    END IF;

    -- evidence_ids: carried as a session-local parameter set by the Memory Manager
    -- before each write. Defaults to empty array if not set.
    BEGIN
        v_evidence := current_setting('agent_mem.evidence_ids', true)::BIGINT[];
    EXCEPTION WHEN OTHERS THEN
        v_evidence := '{}';
    END;
    IF v_evidence IS NULL THEN
        v_evidence := '{}';
    END IF;

    -- Write back wal_lsn to the memory row (within same transaction)
    UPDATE agent_memory
       SET wal_lsn = v_wal_lsn
     WHERE id = NEW.id;

    -- Append immutable timeline record
    INSERT INTO agent_memory_timeline
        (memory_id, seq, wal_lsn, logical_ts, evidence_ids, digest, op)
    VALUES
        (NEW.id, NEW.commit_seq_no, v_wal_lsn, NEW.logical_ts, v_evidence, v_digest, v_op);

    RETURN NEW;
END;
$$;

-- ---------------------------------------------------------------------------
-- Attach trigger to agent_memory
-- ---------------------------------------------------------------------------
DROP TRIGGER IF EXISTS trg_memory_audit ON agent_memory;
CREATE TRIGGER trg_memory_audit
    AFTER INSERT OR UPDATE
    ON agent_memory
    FOR EACH ROW
    EXECUTE FUNCTION trg_memory_audit_fn();
