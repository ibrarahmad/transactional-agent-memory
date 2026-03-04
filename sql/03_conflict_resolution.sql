-- =============================================================================
-- Transactional Agent Memory: Conflict Resolution Policies
-- =============================================================================

CREATE TABLE IF NOT EXISTS agent_arbitration_policy (
    policy_name     TEXT    PRIMARY KEY,
    resolver_fn     TEXT    NOT NULL,
    description     TEXT
);

INSERT INTO agent_arbitration_policy (policy_name, resolver_fn, description) VALUES
    ('last-writer-wins', 'arb_last_writer_wins',  'Incoming payload wins'),
    ('priority',         'arb_priority_merge',     'Higher priority field wins'),
    ('crdt-append',      'arb_crdt_append',        'Commutative array-union merge')
ON CONFLICT (policy_name) DO UPDATE SET resolver_fn=EXCLUDED.resolver_fn;

CREATE OR REPLACE FUNCTION arb_last_writer_wins(p_stored JSONB, p_incoming JSONB)
RETURNS JSONB LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT p_incoming; $$;

CREATE OR REPLACE FUNCTION arb_priority_merge(p_stored JSONB, p_incoming JSONB)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE
    s NUMERIC := (p_stored   ->> 'priority')::NUMERIC;
    i NUMERIC := (p_incoming ->> 'priority')::NUMERIC;
BEGIN
    IF s IS NULL OR i IS NULL THEN RETURN p_incoming; END IF;
    RETURN CASE WHEN i >= s THEN p_incoming ELSE p_stored END;
END; $$;

CREATE OR REPLACE FUNCTION arb_crdt_append(p_stored JSONB, p_incoming JSONB)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE
    result JSONB := p_stored;
    k      TEXT;
BEGIN
    FOR k IN SELECT jsonb_object_keys(p_incoming) LOOP
        IF jsonb_typeof(p_stored->k) = 'array' AND jsonb_typeof(p_incoming->k) = 'array' THEN
            result := jsonb_set(result, ARRAY[k],
                (SELECT jsonb_agg(DISTINCT elem) FROM (
                    SELECT jsonb_array_elements(p_stored->k)   elem
                    UNION
                    SELECT jsonb_array_elements(p_incoming->k) elem
                ) x));
        ELSE
            result := jsonb_set(result, ARRAY[k], p_incoming->k, true);
        END IF;
    END LOOP;
    RETURN result;
END; $$;

CREATE OR REPLACE FUNCTION conflict_resolve(p_stored JSONB, p_incoming JSONB, p_policy TEXT)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
DECLARE fn TEXT; result JSONB;
BEGIN
    SELECT resolver_fn INTO fn FROM agent_arbitration_policy WHERE policy_name = p_policy;
    IF fn IS NULL THEN RAISE EXCEPTION 'Unknown policy: %', p_policy; END IF;
    EXECUTE format('SELECT %I($1, $2)', fn) INTO result USING p_stored, p_incoming;
    RETURN result;
END; $$;
