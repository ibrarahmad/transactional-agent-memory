-- =============================================================================
-- Transactional Agent Memory: Core Write Procedure (Algorithm 2 from paper)
-- Implements:
--   - SELECT FOR UPDATE for existing-row serialization
--   - pg_advisory_xact_lock for new-key first-insert serialization
--   - Version check and conflict resolution
--   - Upsert with trigger-based timeline append
-- =============================================================================

CREATE OR REPLACE FUNCTION agent_memory_write(
    p_aid          TEXT,
    p_key          TEXT,
    p_payload      JSONB,
    p_payload_text TEXT,
    p_v_exp        BIGINT,     -- Expected commit_seq_no (0 for new keys)
    p_policy       TEXT,
    p_evidence_ids BIGINT[]
)
RETURNS TABLE (out_seq BIGINT, out_ts TIMESTAMPTZ)
LANGUAGE plpgsql AS $$
DECLARE
    v_row          agent_memory%ROWTYPE;
    v_merged_pay   JSONB;
    v_merged_txt   TEXT;
    v_new_seq      BIGINT;
    v_new_ts       TIMESTAMPTZ;
BEGIN
    -- Pass evidence_ids to trigger via session-local GUC
    PERFORM set_config('agent_mem.evidence_ids', p_evidence_ids::TEXT, true);

    -- Try to lock existing row
    SELECT * INTO v_row
      FROM agent_memory
     WHERE agent_id = p_aid AND key = p_key
       FOR UPDATE;

    IF NOT FOUND THEN
        -- New key: advisory lock serializes concurrent first-inserts
        PERFORM pg_advisory_xact_lock(hashtext(p_aid || ':' || p_key));

        SELECT * INTO v_row
          FROM agent_memory
         WHERE agent_id = p_aid AND key = p_key
           FOR UPDATE;

        IF NOT FOUND THEN
            v_merged_pay := p_payload;
            v_merged_txt := p_payload_text;
        ELSE
            -- Concurrent agent inserted; resolve conflict
            v_merged_pay := conflict_resolve(v_row.payload, p_payload, p_policy);
            v_merged_txt := p_payload_text;
        END IF;
    ELSE
        IF v_row.commit_seq_no != p_v_exp THEN
            -- Version diverged: concurrent write detected
            v_merged_pay := conflict_resolve(v_row.payload, p_payload, p_policy);
            v_merged_txt := p_payload_text;
        ELSE
            v_merged_pay := p_payload;
            v_merged_txt := p_payload_text;
        END IF;
    END IF;

    v_new_seq := nextval('agent_memory_seq');
    v_new_ts  := transaction_timestamp();

    -- Upsert; AFTER trigger captures WAL LSN and appends timeline row
    INSERT INTO agent_memory (agent_id, key, payload, payload_text, commit_seq_no, logical_ts)
    VALUES (p_aid, p_key, v_merged_pay, v_merged_txt, v_new_seq, v_new_ts)
    ON CONFLICT (agent_id, key) DO UPDATE SET
        payload       = EXCLUDED.payload,
        payload_text  = EXCLUDED.payload_text,
        commit_seq_no = EXCLUDED.commit_seq_no,
        logical_ts    = EXCLUDED.logical_ts,
        updated_at    = clock_timestamp();

    RETURN QUERY SELECT v_new_seq, v_new_ts;
END;
$$;
