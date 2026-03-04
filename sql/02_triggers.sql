-- =============================================================================
-- Transactional Agent Memory: Audit Trigger
-- Fires AFTER INSERT OR UPDATE on agent_memory.
-- Captures pg_current_wal_lsn() as actual WAL position at commit time.
-- Both the memory row and the timeline row commit atomically.
-- =============================================================================

-- Helper: compute SHA-256 of committed payload
CREATE OR REPLACE FUNCTION agent_mem_payload_digest(p_payload JSONB, p_text TEXT)
RETURNS BYTEA
LANGUAGE plpgsql IMMUTABLE CALLED ON NULL INPUT
AS $$
DECLARE
    raw TEXT;
BEGIN
    raw := COALESCE(p_payload::TEXT, p_text, '');
    BEGIN
        RETURN digest(raw, 'sha256');  -- requires pgcrypto
    EXCEPTION WHEN undefined_function THEN
        RETURN decode(md5(raw), 'hex');  -- fallback
    END;
END;
$$;

-- Main audit trigger function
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
    -- Capture actual WAL write position within the committing transaction.
    -- pg_current_wal_lsn() is available in PostgreSQL 10+.
    v_wal_lsn := pg_current_wal_lsn();

    -- SHA-256 of the committed (arbitration-resolved) payload
    v_digest := agent_mem_payload_digest(NEW.payload, NEW.payload_text);

    v_op := CASE TG_OP WHEN 'INSERT' THEN 'I' ELSE 'U' END;

    -- evidence_ids passed via session-local GUC from Memory Manager
    BEGIN
        v_evidence := current_setting('agent_mem.evidence_ids', true)::BIGINT[];
    EXCEPTION WHEN OTHERS THEN
        v_evidence := '{}';
    END;
    IF v_evidence IS NULL THEN v_evidence := '{}'; END IF;

    -- Write WAL LSN back to the memory row (same transaction)
    UPDATE agent_memory SET wal_lsn = v_wal_lsn WHERE id = NEW.id;

    -- Append immutable timeline record
    INSERT INTO agent_memory_timeline
        (memory_id, seq, wal_lsn, logical_ts, evidence_ids, digest, op)
    VALUES
        (NEW.id, NEW.commit_seq_no, v_wal_lsn, NEW.logical_ts, v_evidence, v_digest, v_op);

    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_memory_audit ON agent_memory;
CREATE TRIGGER trg_memory_audit
    AFTER INSERT OR UPDATE
    ON agent_memory
    FOR EACH ROW
    EXECUTE FUNCTION trg_memory_audit_fn();
