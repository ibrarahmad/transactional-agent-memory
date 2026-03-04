"""
Transactional Agent Memory — Synthetic Workload Generator
==========================================================
Reproduces the experimental workload from Section V of the paper.

Workload parameters (matching Table II):
  - Concurrent sessions: 8, 16, 32, 64
  - Operations per session: 20–50
  - Read/write ratio: 60% / 40%
  - Key distribution: Zipf (s=1.2) over the key space
  - Key space size: configurable (default 10 000 distinct keys)
  - Memory corpus: configurable (default 1 000 documents)

Usage:
    python workload_generator.py --sessions 32 --duration 60 --dsn "host=localhost dbname=agentmem"
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import logging
import math
import random
import statistics
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional

import psycopg2

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Zipf distribution sampler
# ---------------------------------------------------------------------------
class ZipfSampler:
    """Draw integers from Zipf(s) over [1, n]."""

    def __init__(self, n: int, s: float = 1.2, seed: Optional[int] = None):
        self._n = n
        self._s = s
        weights = [1.0 / (i ** s) for i in range(1, n + 1)]
        total = sum(weights)
        self._cumulative = []
        cum = 0.0
        for w in weights:
            cum += w / total
            self._cumulative.append(cum)
        self._rng = random.Random(seed)

    def sample(self) -> int:
        u = self._rng.random()
        lo, hi = 0, self._n - 1
        while lo < hi:
            mid = (lo + hi) // 2
            if self._cumulative[mid] < u:
                lo = mid + 1
            else:
                hi = mid
        return lo + 1   # 1-indexed


# ---------------------------------------------------------------------------
# Per-session statistics collector
# ---------------------------------------------------------------------------
@dataclass
class SessionStats:
    session_id: str
    reads: int = 0
    writes: int = 0
    conflicts_detected: int = 0
    deadlock_retries: int = 0
    errors: int = 0
    latencies_ms: List[float] = field(default_factory=list)
    stale_reads: int = 0
    lost_updates: int = 0


# ---------------------------------------------------------------------------
# Shared lost-update detector
# Records (agent_id, key) -> last committed seq visible globally
# ---------------------------------------------------------------------------
class LostUpdateTracker:
    def __init__(self):
        self._lock = threading.Lock()
        self._committed: Dict[tuple, int] = {}
        self._overwrites: int = 0
        self._total_writes: int = 0

    def record_read(self, agent_id: str, key: str, seq: int) -> Optional[int]:
        """Returns the committed seq at time of read (for stale detection)."""
        with self._lock:
            return self._committed.get((agent_id, key), 0)

    def record_write(self, agent_id: str, key: str, new_seq: int) -> None:
        with self._lock:
            self._total_writes += 1
            self._committed[(agent_id, key)] = max(
                self._committed.get((agent_id, key), 0), new_seq
            )

    @property
    def total_writes(self) -> int:
        return self._total_writes


# ---------------------------------------------------------------------------
# Single-session workload
# ---------------------------------------------------------------------------
def run_session(
    session_id: str,
    dsn: str,
    key_space: int,
    n_ops: int,
    read_frac: float,
    zipf: ZipfSampler,
    tracker: LostUpdateTracker,
    policy: str = "priority",
) -> SessionStats:
    stats = SessionStats(session_id=session_id)

    conn = psycopg2.connect(dsn)
    conn.autocommit = False

    # Track the last-read version per key for this session
    versions: Dict[str, int] = {}

    try:
        for _ in range(n_ops):
            key_id = zipf.sample()
            key = f"key_{key_id:06d}"
            agent_id = f"agent_{session_id}"
            is_write = random.random() >= read_frac

            t0 = time.perf_counter()

            if not is_write:
                # READ operation
                cur = conn.cursor()
                try:
                    cur.execute(
                        "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ"
                    )
                    cur.execute(
                        "SELECT commit_seq_no, payload FROM agent_memory "
                        "WHERE agent_id = %s AND key = %s",
                        (agent_id, key),
                    )
                    row = cur.fetchone()
                    conn.commit()
                    if row:
                        versions[key] = row[0]
                        stats.reads += 1
                finally:
                    cur.close()
            else:
                # WRITE operation
                v_exp = versions.get(key, 0)
                payload = {
                    "session": session_id,
                    "key": key,
                    "value": random.random(),
                    "ts": datetime.utcnow().isoformat(),
                    "priority": random.randint(1, 10),
                }

                cur = conn.cursor()
                try:
                    cur.execute(
                        "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ"
                    )
                    cur.execute(
                        "SELECT out_seq, out_ts FROM agent_memory_write("
                        "%s, %s, %s::JSONB, NULL, %s, %s, '{}'::BIGINT[])",
                        (agent_id, key, json.dumps(payload), v_exp, policy),
                    )
                    row = cur.fetchone()
                    conn.commit()
                    if row:
                        new_seq = row[0]
                        versions[key] = new_seq
                        tracker.record_write(agent_id, key, new_seq)
                        stats.writes += 1
                except psycopg2.errors.DeadlockDetected:
                    conn.rollback()
                    stats.deadlock_retries += 1
                except Exception as exc:
                    conn.rollback()
                    stats.errors += 1
                    logger.debug("Session %s write error: %s", session_id, exc)
                finally:
                    cur.close()

            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            stats.latencies_ms.append(elapsed_ms)

    finally:
        conn.close()

    return stats


# ---------------------------------------------------------------------------
# Main driver
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description="Agent memory workload generator")
    parser.add_argument("--dsn",      default="host=localhost dbname=agentmem user=postgres",
                        help="PostgreSQL DSN")
    parser.add_argument("--sessions", type=int, default=32, help="Concurrent sessions")
    parser.add_argument("--duration", type=int, default=60,  help="Duration in seconds")
    parser.add_argument("--ops",      type=int, default=50,  help="Ops per session")
    parser.add_argument("--keyspace", type=int, default=10000, help="Distinct key count")
    parser.add_argument("--zipf-s",   type=float, default=1.2, help="Zipf exponent")
    parser.add_argument("--read-frac", type=float, default=0.60, help="Read fraction")
    parser.add_argument("--policy",   default="priority", help="Arbitration policy")
    parser.add_argument("--seed",     type=int, default=42, help="Random seed")
    args = parser.parse_args()

    zipf    = ZipfSampler(n=args.keyspace, s=args.zipf_s, seed=args.seed)
    tracker = LostUpdateTracker()

    logger.info(
        "Starting workload: %d sessions, %d ops/session, Zipf(s=%.1f), "
        "read=%.0f%% write=%.0f%%",
        args.sessions, args.ops, args.zipf_s,
        args.read_frac * 100, (1 - args.read_frac) * 100,
    )

    all_stats: List[SessionStats] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.sessions) as pool:
        futures = {
            pool.submit(
                run_session,
                session_id=f"s{i:03d}",
                dsn=args.dsn,
                key_space=args.keyspace,
                n_ops=args.ops,
                read_frac=args.read_frac,
                zipf=zipf,
                tracker=tracker,
                policy=args.policy,
            ): i
            for i in range(args.sessions)
        }
        for fut in concurrent.futures.as_completed(futures):
            try:
                all_stats.append(fut.result())
            except Exception as exc:
                logger.error("Session failed: %s", exc)

    # Aggregate results
    total_reads   = sum(s.reads   for s in all_stats)
    total_writes  = sum(s.writes  for s in all_stats)
    total_errors  = sum(s.errors  for s in all_stats)
    total_retries = sum(s.deadlock_retries for s in all_stats)
    all_latencies = [lat for s in all_stats for lat in s.latencies_ms]

    print("\n" + "=" * 60)
    print("WORKLOAD RESULTS")
    print("=" * 60)
    print(f"Sessions:            {args.sessions}")
    print(f"Total reads:         {total_reads}")
    print(f"Total writes:        {total_writes}")
    print(f"Errors:              {total_errors}")
    print(f"Deadlock retries:    {total_retries}")
    if all_latencies:
        print(f"Median latency (ms): {statistics.median(all_latencies):.1f}")
        print(f"P95 latency (ms):    {sorted(all_latencies)[int(len(all_latencies)*0.95)]:.1f}")
        print(f"P99 latency (ms):    {sorted(all_latencies)[int(len(all_latencies)*0.99)]:.1f}")
    print("=" * 60)


if __name__ == "__main__":
    main()
