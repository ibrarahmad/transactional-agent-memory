# Transactional Agent Memory

Reference implementation for the paper:

**"Transactional Agent Memory: A Database-Native Architecture for Strict Consistency and Deterministic Conflict Resolution"**
Ibrar Ahmed — IEEE Access, 2025

## Overview

This repository contains the complete source code, DDL, PL/pgSQL functions, Python client, and synthetic workload generator described in the paper. All components are tested on PostgreSQL 14–16.

### What is included

| File | Purpose |
|------|---------|
| `sql/01_schema.sql` | Table and index definitions (`agent_memory`, `agent_memory_timeline`) |
| `sql/02_triggers.sql` | Audit trigger: captures WAL LSN and SHA-256 digest atomically |
| `sql/03_conflict_resolution.sql` | Arbitration policies (last-writer-wins, priority, CRDT-append) |
| `sql/04_memory_write_procedure.sql` | Core write procedure (Algorithm 2 from paper) |
| `sql/05_time_travel_and_audit.sql` | Time-travel reads and audit trace extraction |
| `python/memory_manager.py` | Python Memory Manager client |
| `python/workload_generator.py` | Synthetic workload (Zipf key distribution, configurable concurrency) |

## Quick Start

### 1. Requirements

- PostgreSQL 14 or later (16 recommended)
- Python 3.9+, `psycopg2-binary`
- Optional: community vector extension for the `embedding` column and HNSW index

```bash
pip install psycopg2-binary
```

### 2. Create the schema

```bash
psql -d your_database -f sql/01_schema.sql
psql -d your_database -f sql/02_triggers.sql
psql -d your_database -f sql/03_conflict_resolution.sql
psql -d your_database -f sql/04_memory_write_procedure.sql
psql -d your_database -f sql/05_time_travel_and_audit.sql
```

### 3. Basic usage from Python

```python
from python.memory_manager import MemoryManager

mm = MemoryManager(dsn="host=localhost dbname=agentmem user=postgres")
mm.connect()

# Write with conflict detection
result = mm.write(
    agent_id="agent1",
    key="portfolio",
    payload={"equity": 0.6, "bonds": 0.4, "priority": 8},
    expected_version=0,       # 0 = new key
    policy="priority",
    evidence_ids=[101, 202],  # document IDs that drove this write
)
print(f"Committed: seq={result.commit_seq_no}, ts={result.logical_ts}")

# Read current state
record = mm.read("agent1", "portfolio")
print(f"Current: {record.payload}")

# Time-travel read
old = mm.read_at_seq("agent1", "portfolio", seq=result.commit_seq_no - 1)

# Audit trace
trace = mm.audit("agent1", ts_start=..., ts_end=...)
```

### 4. Direct SQL usage

```sql
-- Write with conflict detection (calls Algorithm 2 from paper)
SELECT out_seq, out_ts
  FROM agent_memory_write(
    'agent1',           -- agent_id
    'portfolio',        -- key
    '{"equity":0.6}'::JSONB,  -- payload
    NULL,               -- payload_text (NULL if using JSONB)
    0,                  -- expected version (0 = new key)
    'priority',         -- arbitration policy
    ARRAY[101, 202]     -- evidence_ids
  );

-- Time-travel read
SELECT * FROM agent_memory_at_seq('agent1', 'portfolio', 42);
SELECT * FROM agent_memory_at_time('agent1', 'portfolio', '2025-01-15 14:00:00+00');

-- Audit trace
SELECT * FROM agent_audit_trace('agent1', '2025-01-15 00:00:00+00', NOW());

-- Integrity check
SELECT * FROM agent_memory_verify_integrity('agent1') WHERE mismatch;
```

## Reproducing the Paper Experiments

The workload generator replicates the experimental setup from Section V:

```bash
# 64 concurrent sessions, 50 ops/session, Zipf(s=1.2), 60% reads
python python/workload_generator.py \
  --dsn "host=localhost dbname=agentmem" \
  --sessions 64 \
  --ops 50 \
  --zipf-s 1.2 \
  --read-frac 0.60 \
  --policy priority
```

Results include median and P95/P99 latencies, deadlock retry counts, and throughput.

## Key Design Decisions

### Why advisory locks for new keys?

`SELECT FOR UPDATE` only locks rows that already exist. Two agents inserting the same new key simultaneously both find no row, skip locking, and race to INSERT. PostgreSQL's unique constraint rejects the second insert but the conflict detection in the version-check path is bypassed entirely. The advisory lock (`pg_advisory_xact_lock`) serializes first-insert attempts without requiring any pre-existing row.

### Why `pg_current_wal_lsn()` in the trigger?

Calling `pg_current_wal_lsn()` inside an `AFTER INSERT OR UPDATE` trigger captures the WAL write position at the point the trigger fires — which is within the committing transaction. This provides a true WAL LSN associated with the commit rather than an application-generated sequence number, enabling WAL-ordered audit export via logical decoding.

### Why `transaction_timestamp()` and not `clock_timestamp()`?

`transaction_timestamp()` is stable within a transaction (returns the same value regardless of how many statements execute). It records when the transaction began, which is the correct reference point for begin-time time-travel queries. `clock_timestamp()` records wall-clock time at each statement and is stored separately in `updated_at` for monitoring purposes.

## Conflict Resolution Policies

| Policy | Behavior |
|--------|----------|
| `last-writer-wins` | Incoming payload always wins |
| `priority` | Payload with higher `priority` field wins; falls back to LWW |
| `crdt-append` | Array fields merged by union; scalar fields by LWW |
| custom | Register any PL/pgSQL function as a new policy |

Register a custom policy:
```sql
INSERT INTO agent_arbitration_policy (policy_name, resolver_fn, description)
VALUES ('domain-merge', 'my_custom_resolver', 'Domain-specific merge logic');
```

## Citation

```bibtex
@article{ahmed2025transactional,
  author  = {Ibrar Ahmed},
  title   = {Transactional Agent Memory: A Database-Native Architecture for
             Strict Consistency and Deterministic Conflict Resolution},
  journal = {IEEE Access},
  year    = {2025},
  doi     = {10.1109/ACCESS.2025.DOI}
}
```

## License

MIT License. See LICENSE file.
