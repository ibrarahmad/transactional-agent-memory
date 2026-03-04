-- =============================================================================
-- Transactional Agent Memory: Core Write Procedure
-- Implements Algorithm 2 from the paper exactly, including:
--   - SELECT FOR UPDATE for existing-row serialization
--   - pg_advisory_xact_lock for new-key first-insert serialization
--   - Version check and conflict resolution
--   - Upsert with trigger-based timeline append
-- =============================================================================

CREATE OR REPLACE FUNCTION agent_memory_write(
    p_aid          TEXT,       -- agent identifier
    p_key          TEXT,       -- memory slot name
    p_payload      JSONB,      -- new payload
    p_payload_text TEXT,       -- new payload (text form, use NULL if JSONB)
    p_v_exp        BIGINT,     -- expected commit_seq_no (0 for new keys)
    p_policy       TEXT,       -- arbitration policy name
    p_evidence_ids BIGINT[]    -- caller-supplied evidence identifiers
)
RETURNS TABLE (
    out_seq        BIGINT,
    out_ts         TIMESTAMPTZ
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_row          agent_memory%ROWTYPE;
    v_merged_pay   JSONB;
    v_merged_txt   TEXT;
    v_new_seq      BIGINT;
    v_new_ts       TIMESTAMPTZ;
    v_adv_key      BIGINT;
BEGIN
    -- Pass evidence_ids to the trigger via a session-local GUC.
    -- The trigger reads this to populate agent_memory_timeline.evidence_ids.
    PERFORM set_config(
        'agent_mem.evidence_ids',
        p_evidence_ids::TEXT,
        true   -- local to current transaction
    );

    -- -------------------------------------------------------------------------
    -- Attempt to lock existing row
    -- -------------------------------------------------------------------------
    SELECT * INTO v_row
      FROM agent_memory
     WHERE agent_id = p_aid AND key = p_key
     FOR UPDATE;

    IF NOT FOUND THEN
        -- -----------------------------------------------------------------------
        -- New key path: acquire advisory lock to serialize concurrent first inserts
        -- The lock key is derived from (agent_id, key); scope is transaction-local.
        -- -----------------------------------------------------------------------
        v_adv_key := hashtext(p_aid || ':' || p_key);
        PERFORM pg_advisory_xact_lock(v_adv_key);

        -- Re-check after acquiring advisory lock
        SELECT * INTO v_row
          FROM agent_memory
           WHERE agent_id = p_aid AND key = p_key
           FOR UPDATE;

        IF NOT FOUND THEN
            -- First writer for this key; no conflict
            v_merged_pay := p_payload;
            v_merged_txt := p_payload_text;
        ELSE
            -- Another agent inserted concurrently; treat as conflict
            v_merged_pay := conflict_resolve(v_row.payload, p_payload, p_policy);
            v_merged_txt := p_payload_text;  -- text conflicts use last-writer
        END IF;

    ELSE
        -- -----------------------------------------------------------------------
        -- Existing key path: check version
        -- -----------------------------------------------------------------------
        IF v_row.commit_seq_no != p_v_exp THEN
            -- Version diverged: concurrent write detected
            v_merged_pay := conflict_resolve(v_row.payload, p_payload, p_policy);
            v_merged_txt := p_payload_text;
        ELSE
            -- No conflict
            v_merged_pay := p_payload;
            v_merged_txt := p_payload_text;
        END IF;
    END IF;

    -- -------------------------------------------------------------------------
    -- Advance the application sequence
    -- -------------------------------------------------------------------------
    v_new_seq := nextval('agent_memory_seq');
    v_new_ts  := transaction_timestamp();

    -- -------------------------------------------------------------------------
    -- Upsert: INSERT or UPDATE.
    -- The AFTER trigger (trg_memory_audit) fires here and:
    --   (a) captures pg_current_wal_lsn() into agent_memory.wal_lsn
    --   (b) appends a row to agent_memory_timeline
    -- Both happen within this same transaction (atomic).
    -- -------------------------------------------------------------------------
    INSERT INTO agent_memory
        (agent_id, key, payload, payload_text, commit_seq_no, logical_ts)
    VALUES
        (p_aid, p_key, v_merged_pay, v_merged_txt, v_new_seq, v_new_ts)
    ON CONFLICT (agent_id, key) DO UPDATE
        SET payload       = EXCLUDED.payload,
            payload_text  = EXCLUDED.payload_text,
            commit_seq_no = EXCLUDED.commit_seq_no,
            logical_ts    = EXCLUDED.logical_ts,
            updated_at    = clock_timestamp();

    RETURN QUERY SELECT v_new_seq, v_new_ts;
END;
$$;

-- ---------------------------------------------------------------------------
-- Convenience wrapper: write with default policy and no evidence IDs
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agent_memory_write_simple(
    p_aid      TEXT,
    p_key      TEXT,
    p_payload  JSONB,
    p_v_exp    BIGINT  DEFAULT 0,
    p_policy   TEXT    DEFAULT 'priority'
)
RETURNS TABLE (out_seq BIGINT, out_ts TIMESTAMPTZ)
LANGUAGE sql
AS $$
    SELECT * FROM agent_memory_write(p_aid, p_key, p_payload, NULL, p_v_exp, p_policy, '{}');
$$;
