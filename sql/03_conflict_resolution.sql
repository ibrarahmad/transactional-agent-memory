-- =============================================================================
-- Transactional Agent Memory: Conflict Resolution Functions
-- Arbitration policies registered as PL/pgSQL functions.
-- Applications replace or extend these without schema changes.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Policy catalog: maps policy names to resolver function names
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_arbitration_policy (
    policy_name     TEXT    PRIMARY KEY,
    resolver_fn     TEXT    NOT NULL,   -- qualified function name
    description     TEXT
);

INSERT INTO agent_arbitration_policy (policy_name, resolver_fn, description)
VALUES
    ('last-writer-wins', 'arb_last_writer_wins',   'Discard stored; accept incoming'),
    ('priority',         'arb_priority_merge',      'Return higher-priority payload'),
    ('crdt-append',      'arb_crdt_append',         'Commutative append merge')
ON CONFLICT (policy_name) DO UPDATE
    SET resolver_fn = EXCLUDED.resolver_fn,
        description = EXCLUDED.description;

-- ---------------------------------------------------------------------------
-- Policy: last-writer-wins
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION arb_last_writer_wins(
    p_stored    JSONB,
    p_incoming  JSONB
)
RETURNS JSONB
LANGUAGE sql IMMUTABLE STRICT
AS $$
    SELECT p_incoming;
$$;

-- ---------------------------------------------------------------------------
-- Policy: priority merge
-- Expects payloads to carry a numeric "priority" field.
-- Falls back to last-writer-wins if either lacks the field.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION arb_priority_merge(
    p_stored    JSONB,
    p_incoming  JSONB
)
RETURNS JSONB
LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    stored_pri   NUMERIC;
    incoming_pri NUMERIC;
BEGIN
    stored_pri   := (p_stored   ->> 'priority')::NUMERIC;
    incoming_pri := (p_incoming ->> 'priority')::NUMERIC;

    IF stored_pri IS NULL OR incoming_pri IS NULL THEN
        -- Fall back to last-writer-wins when priority field is absent
        RETURN p_incoming;
    END IF;

    IF incoming_pri >= stored_pri THEN
        RETURN p_incoming;
    ELSE
        RETURN p_stored;
    END IF;
END;
$$;

-- ---------------------------------------------------------------------------
-- Policy: CRDT-style commutative append merge
-- Merges array fields by union; merges scalar fields by last-writer-wins.
-- This is a simplified grow-only set (G-Set) merge over JSONB array values.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION arb_crdt_append(
    p_stored    JSONB,
    p_incoming  JSONB
)
RETURNS JSONB
LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    result       JSONB := p_stored;
    k            TEXT;
    stored_val   JSONB;
    incoming_val JSONB;
BEGIN
    -- Iterate over keys in the incoming payload
    FOR k IN SELECT jsonb_object_keys(p_incoming)
    LOOP
        stored_val   := p_stored   -> k;
        incoming_val := p_incoming -> k;

        IF jsonb_typeof(stored_val)   = 'array'
           AND jsonb_typeof(incoming_val) = 'array'
        THEN
            -- Union of array elements (order-independent, deduplicating)
            result := jsonb_set(
                result, ARRAY[k],
                (SELECT jsonb_agg(DISTINCT elem)
                 FROM (
                     SELECT jsonb_array_elements(stored_val)   AS elem
                     UNION
                     SELECT jsonb_array_elements(incoming_val) AS elem
                 ) merged)
            );
        ELSE
            -- Scalar: last-writer-wins
            result := jsonb_set(result, ARRAY[k], incoming_val, true);
        END IF;
    END LOOP;

    RETURN result;
END;
$$;

-- ---------------------------------------------------------------------------
-- Dispatcher: look up policy and invoke the registered resolver
-- Used by the Memory Manager write procedure.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION conflict_resolve(
    p_stored    JSONB,
    p_incoming  JSONB,
    p_policy    TEXT
)
RETURNS JSONB
LANGUAGE plpgsql STABLE
AS $$
DECLARE
    fn_name TEXT;
    result  JSONB;
BEGIN
    SELECT resolver_fn INTO fn_name
      FROM agent_arbitration_policy
     WHERE policy_name = p_policy;

    IF fn_name IS NULL THEN
        RAISE EXCEPTION 'Unknown arbitration policy: %', p_policy;
    END IF;

    EXECUTE format('SELECT %I($1, $2)', fn_name)
        INTO result
        USING p_stored, p_incoming;

    RETURN result;
END;
$$;
