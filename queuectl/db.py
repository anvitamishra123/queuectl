"""
SQLite persistence layer for queuectl.

Design notes
------------
* A single SQLite file (default: ./queuectl_data/queuectl.db) backs all state:
  jobs, config and worker registry. SQLite gives us durability across
  restarts for free and, more importantly, gives us a serialization point
  we can use to prevent two worker *processes* from claiming the same job.
* Every worker process opens its own connection. To atomically "claim" a
  job we run `BEGIN IMMEDIATE`, which acquires SQLite's RESERVED lock right
  away. Only one connection can hold that lock at a time, so the
  select-then-update that claims a pending job is race-free even across
  OS processes (not just threads). Competing workers simply block for a
  moment on BEGIN IMMEDIATE and retry.
* WAL mode is enabled for better read/write concurrency while workers poll.
"""

import json
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone

DEFAULT_DATA_DIR = os.environ.get("QUEUECTL_DATA_DIR", os.path.join(os.getcwd(), "queuectl_data"))
DEFAULT_DB_PATH = os.environ.get("QUEUECTL_DB_PATH", os.path.join(DEFAULT_DATA_DIR, "queuectl.db"))
PID_FILE = os.path.join(DEFAULT_DATA_DIR, "workers.pid")
LOG_DIR = os.path.join(DEFAULT_DATA_DIR, "job_logs")

_local = threading.local()


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ensure_dirs():
    os.makedirs(DEFAULT_DATA_DIR, exist_ok=True)
    os.makedirs(LOG_DIR, exist_ok=True)


def get_conn():
    """Return a connection unique to this process (and thread)."""
    ensure_dirs()
    conn = getattr(_local, "conn", None)
    if conn is None:
        conn = sqlite3.connect(DEFAULT_DB_PATH, timeout=30, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=30000;")
        _local.conn = conn
        init_schema(conn)
    return conn


def init_schema(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            command TEXT NOT NULL,
            state TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            max_retries INTEGER NOT NULL DEFAULT 3,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            next_run_at TEXT,
            locked_by TEXT,
            last_error TEXT,
            last_exit_code INTEGER
        );
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS config (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state);")
    # seed default config if missing
    defaults = {"max_retries": "3", "backoff_base": "2", "poll_interval": "1"}
    for k, v in defaults.items():
        conn.execute("INSERT OR IGNORE INTO config(key, value) VALUES (?, ?)", (k, v))


@contextmanager
def immediate_transaction(conn):
    """Acquire SQLite's write lock up front so claim logic is atomic
    across processes. Retries briefly on 'database is locked'."""
    while True:
        try:
            conn.execute("BEGIN IMMEDIATE")
            break
        except sqlite3.OperationalError as e:
            if "locked" in str(e).lower():
                time.sleep(0.05)
                continue
            raise
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


# ---------------------------------------------------------------- config --

def get_config(key, default=None):
    conn = get_conn()
    row = conn.execute("SELECT value FROM config WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def set_config(key, value):
    conn = get_conn()
    conn.execute(
        "INSERT INTO config(key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)),
    )


def all_config():
    conn = get_conn()
    rows = conn.execute("SELECT key, value FROM config").fetchall()
    return {k: v for k, v in rows}


# ------------------------------------------------------------------ jobs --

def job_exists(job_id):
    conn = get_conn()
    return conn.execute("SELECT 1 FROM jobs WHERE id=?", (job_id,)).fetchone() is not None


def insert_job(job_id, command, max_retries):
    conn = get_conn()
    ts = now_iso()
    conn.execute(
        """INSERT INTO jobs (id, command, state, attempts, max_retries,
                              created_at, updated_at, next_run_at)
           VALUES (?, ?, 'pending', 0, ?, ?, ?, ?)""",
        (job_id, command, max_retries, ts, ts, ts),
    )


def get_job(job_id):
    conn = get_conn()
    row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
    if row is None:
        return None
    cols = [d[0] for d in conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).description]
    return dict(zip(cols, row))


def _row_to_dict(cursor, row):
    cols = [d[0] for d in cursor.description]
    return dict(zip(cols, row))


def list_jobs(state=None):
    conn = get_conn()
    if state:
        cur = conn.execute("SELECT * FROM jobs WHERE state=? ORDER BY created_at ASC", (state,))
    else:
        cur = conn.execute("SELECT * FROM jobs ORDER BY created_at ASC")
    return [_row_to_dict(cur, r) for r in cur.fetchall()]


def claim_next_job(worker_id):
    """Atomically pick one eligible pending job and mark it processing.
    Returns the job dict, or None if nothing is available."""
    conn = get_conn()
    ts = now_iso()
    with immediate_transaction(conn):
        cur = conn.execute(
            """SELECT id FROM jobs
               WHERE state IN ('pending', 'failed')
                 AND (next_run_at IS NULL OR next_run_at <= ?)
               ORDER BY created_at ASC LIMIT 1""",
            (ts,),
        )
        row = cur.fetchone()
        if row is None:
            return None
        job_id = row[0]
        conn.execute(
            "UPDATE jobs SET state='processing', locked_by=?, updated_at=? WHERE id=?",
            (worker_id, ts, job_id),
        )
    return get_job(job_id)


def mark_completed(job_id, exit_code):
    conn = get_conn()
    conn.execute(
        """UPDATE jobs SET state='completed', updated_at=?, last_exit_code=?,
                            last_error=NULL, locked_by=NULL WHERE id=?""",
        (now_iso(), exit_code, job_id),
    )


def mark_failed_or_dead(job_id, attempts, max_retries, error, exit_code, backoff_base):
    conn = get_conn()
    ts = now_iso()
    if attempts >= max_retries:
        conn.execute(
            """UPDATE jobs SET state='dead', attempts=?, updated_at=?, last_error=?,
                                last_exit_code=?, locked_by=NULL WHERE id=?""",
            (attempts, ts, error, exit_code, job_id),
        )
    else:
        delay = backoff_base ** attempts
        next_run = time.time() + delay
        next_run_iso = datetime.fromtimestamp(next_run, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        conn.execute(
            """UPDATE jobs SET state='failed', attempts=?, updated_at=?, last_error=?,
                                last_exit_code=?, locked_by=NULL, next_run_at=? WHERE id=?""",
            (attempts, ts, error, exit_code, next_run_iso, job_id),
        )


def requeue_from_dlq(job_id):
    conn = get_conn()
    ts = now_iso()
    conn.execute(
        """UPDATE jobs SET state='pending', attempts=0, updated_at=?,
                            next_run_at=?, locked_by=NULL, last_error=NULL
           WHERE id=? AND state='dead'""",
        (ts, ts, job_id),
    )
    return conn.total_changes


def status_summary():
    conn = get_conn()
    cur = conn.execute("SELECT state, COUNT(*) FROM jobs GROUP BY state")
    counts = {row[0]: row[1] for row in cur.fetchall()}
    for s in ("pending", "processing", "completed", "failed", "dead"):
        counts.setdefault(s, 0)
    return counts
