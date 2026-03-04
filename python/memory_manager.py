"""
Transactional Agent Memory — Python Memory Manager
===================================================
Thin client that wraps the PostgreSQL stored procedures.
Implements the Memory Manager interface described in the paper:
  - read()        : snapshot-consistent memory read (relational + optional vector)
  - write()       : conflict-detecting write with advisory lock for new keys
  - time_travel() : point-in-time read from versioned timeline
  - audit()       : ordered audit trace extraction

Requirements:
    pip install psycopg2-binary

Usage:
    mm = MemoryManager(dsn="host=localhost dbname=agentmem user=postgres")
    result = mm.write("agent1", "portfolio", {"equity": 0.6}, policy="priority")
    val    = mm.read("agent1", "portfolio")
"""

from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, Generator, List, Optional

import psycopg2
import psycopg2.extras

logger = logging.getLogger(__name__)


@dataclass
class MemoryRecord:
    agent_id: str
    key: str
    payload: Optional[Dict[str, Any]]
    payload_text: Optional[str]
    commit_seq_no: int
    logical_ts: datetime
    evidence_ids: List[int] = field(default_factory=list)


@dataclass
class WriteResult:
    commit_seq_no: int
    logical_ts: datetime


class MemoryManager:
    """
    Database-native agent memory manager.

    All reads use REPEATABLE READ isolation; writes run the full
    conflict-detection procedure (Algorithm 2 from the paper).
    """

    def __init__(
        self,
        dsn: str,
        default_policy: str = "priority",
        deadlock_retries: int = 3,
        deadlock_backoff_ms: int = 50,
    ):
        self._dsn = dsn
        self._default_policy = default_policy
        self._deadlock_retries = deadlock_retries
        self._deadlock_backoff_ms = deadlock_backoff_ms
        self._conn: Optional[psycopg2.extensions.connection] = None

    # ------------------------------------------------------------------
    # Connection management
    # ------------------------------------------------------------------

    def connect(self) -> None:
        self._conn = psycopg2.connect(
            self._dsn,
            cursor_factory=psycopg2.extras.RealDictCursor,
        )
        self._conn.autocommit = False

    def close(self) -> None:
        if self._conn and not self._conn.closed:
            self._conn.close()

    @contextmanager
    def _transaction(
        self, isolation: str = "REPEATABLE READ"
    ) -> Generator[psycopg2.extensions.cursor, None, None]:
        if self._conn is None or self._conn.closed:
            self.connect()
        assert self._conn is not None
        cur = self._conn.cursor()
        try:
            cur.execute(f"BEGIN TRANSACTION ISOLATION LEVEL {isolation}")
            yield cur
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        finally:
            cur.close()

    # ------------------------------------------------------------------
    # Read: snapshot-consistent, combining relational + optional vector
    # ------------------------------------------------------------------

    def read(
        self,
        agent_id: str,
        key: str,
        embedding: Optional[List[float]] = None,
        top_k: int = 5,
    ) -> Optional[MemoryRecord]:
        """
        Read current memory for (agent_id, key).
        If embedding is provided, performs an approximate-nearest-neighbor
        search over all keys of this agent and returns the closest result
        (requires the vector extension).
        Both queries execute under the same REPEATABLE READ snapshot.
        """
        with self._transaction() as cur:
            if embedding is None:
                cur.execute(
                    """
                    SELECT agent_id, key, payload, payload_text,
                           commit_seq_no, logical_ts
                      FROM agent_memory
                     WHERE agent_id = %s AND key = %s
                    """,
                    (agent_id, key),
                )
                row = cur.fetchone()
                if row is None:
                    return None
                return MemoryRecord(
                    agent_id=row["agent_id"],
                    key=row["key"],
                    payload=row["payload"],
                    payload_text=row["payload_text"],
                    commit_seq_no=row["commit_seq_no"],
                    logical_ts=row["logical_ts"],
                )
            else:
                # Vector path: requires extension installed
                emb_str = "[" + ",".join(str(x) for x in embedding) + "]"
                cur.execute(
                    """
                    SELECT agent_id, key, payload, payload_text,
                           commit_seq_no, logical_ts,
                           embedding <=> %s::vector AS distance
                      FROM agent_memory
                     WHERE agent_id = %s
                     ORDER BY embedding <=> %s::vector
                     LIMIT %s
                    """,
                    (emb_str, agent_id, emb_str, top_k),
                )
                row = cur.fetchone()
                if row is None:
                    return None
                return MemoryRecord(
                    agent_id=row["agent_id"],
                    key=row["key"],
                    payload=row["payload"],
                    payload_text=row["payload_text"],
                    commit_seq_no=row["commit_seq_no"],
                    logical_ts=row["logical_ts"],
                )

    # ------------------------------------------------------------------
    # Write: full conflict-detection procedure (Algorithm 2)
    # ------------------------------------------------------------------

    def write(
        self,
        agent_id: str,
        key: str,
        payload: Optional[Dict[str, Any]] = None,
        payload_text: Optional[str] = None,
        expected_version: int = 0,
        policy: Optional[str] = None,
        evidence_ids: Optional[List[int]] = None,
    ) -> WriteResult:
        """
        Write memory for (agent_id, key) with conflict detection.
        - expected_version: the commit_seq_no of the row when last read.
          Pass 0 for new keys.
        - policy: arbitration policy name ('priority', 'last-writer-wins',
          'crdt-append', or a custom registered function name).
        - evidence_ids: application IDs of inputs that drove this write
          (document IDs, tool call IDs, message IDs).
        Returns WriteResult with new commit_seq_no and logical_ts.
        """
        pol = policy or self._default_policy
        eids = evidence_ids or []
        pay_json = json.dumps(payload) if payload is not None else None

        import time

        last_exc: Optional[Exception] = None
        for attempt in range(self._deadlock_retries):
            try:
                with self._transaction() as cur:
                    cur.execute(
                        """
                        SELECT out_seq, out_ts
                          FROM agent_memory_write(
                                %s, %s, %s::JSONB, %s,
                                %s, %s, %s::BIGINT[]
                               )
                        """,
                        (
                            agent_id, key,
                            pay_json, payload_text,
                            expected_version, pol,
                            "{" + ",".join(str(e) for e in eids) + "}",
                        ),
                    )
                    row = cur.fetchone()
                    assert row is not None
                    return WriteResult(
                        commit_seq_no=row["out_seq"],
                        logical_ts=row["out_ts"],
                    )
            except psycopg2.errors.DeadlockDetected as exc:
                last_exc = exc
                backoff = self._deadlock_backoff_ms * (2 ** attempt) / 1000.0
                logger.warning(
                    "Deadlock on attempt %d for (%s, %s); retrying in %.2fs",
                    attempt + 1, agent_id, key, backoff,
                )
                time.sleep(backoff)

        raise RuntimeError(
            f"Write failed after {self._deadlock_retries} deadlock retries "
            f"for ({agent_id}, {key})"
        ) from last_exc

    # ------------------------------------------------------------------
    # Time-travel read
    # ------------------------------------------------------------------

    def read_at_seq(
        self, agent_id: str, key: str, seq: int
    ) -> Optional[MemoryRecord]:
        with self._transaction() as cur:
            cur.execute(
                """
                SELECT payload, payload_text, seq, logical_ts, digest
                  FROM agent_memory_at_seq(%s, %s, %s)
                """,
                (agent_id, key, seq),
            )
            row = cur.fetchone()
            if row is None:
                return None
            return MemoryRecord(
                agent_id=agent_id,
                key=key,
                payload=row["payload"],
                payload_text=row["payload_text"],
                commit_seq_no=row["seq"],
                logical_ts=row["logical_ts"],
            )

    def read_at_time(
        self, agent_id: str, key: str, ts: datetime
    ) -> Optional[MemoryRecord]:
        with self._transaction() as cur:
            cur.execute(
                """
                SELECT payload, payload_text, seq, logical_ts
                  FROM agent_memory_at_time(%s, %s, %s)
                """,
                (agent_id, key, ts),
            )
            row = cur.fetchone()
            if row is None:
                return None
            return MemoryRecord(
                agent_id=agent_id,
                key=key,
                payload=row["payload"],
                payload_text=row["payload_text"],
                commit_seq_no=row["seq"],
                logical_ts=row["logical_ts"],
            )

    # ------------------------------------------------------------------
    # Audit trace
    # ------------------------------------------------------------------

    def audit(
        self,
        agent_id: str,
        ts_start: datetime,
        ts_end: datetime,
    ) -> List[Dict[str, Any]]:
        """
        Return ordered list of committed writes for agent_id in [ts_start, ts_end].
        """
        with self._transaction() as cur:
            cur.execute(
                """
                SELECT seq, key, logical_ts, wal_lsn::TEXT AS wal_lsn,
                       evidence_ids, digest, op
                  FROM agent_audit_trace(%s, %s, %s)
                """,
                (agent_id, ts_start, ts_end),
            )
            return [dict(row) for row in cur.fetchall()]
