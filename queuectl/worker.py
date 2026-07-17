"""A single worker process: polls the queue, claims a job, runs it,
records the outcome, and repeats until asked to stop.

Graceful shutdown: on SIGTERM/SIGINT we set a flag rather than exiting
immediately. The flag is only checked *between* jobs, so a job that is
already executing is always allowed to finish before the process exits.
"""

import signal
import sys
import time

from . import db
from .executor import execute_command

_should_stop = False


def _handle_signal(signum, frame):
    global _should_stop
    _should_stop = True


def run_worker(worker_id, timeout=None, poll_interval=None):
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    if poll_interval is None:
        poll_interval = float(db.get_config("poll_interval", "1"))

    print(f"[worker {worker_id}] started (pid={__import__('os').getpid()})", flush=True)

    while not _should_stop:
        job = db.claim_next_job(worker_id)
        if job is None:
            time.sleep(poll_interval)
            continue

        print(f"[worker {worker_id}] running job {job['id']}: {job['command']}", flush=True)
        exit_code, error = execute_command(job["id"], job["command"], timeout=timeout)

        if exit_code == 0:
            db.mark_completed(job["id"], exit_code)
            print(f"[worker {worker_id}] job {job['id']} completed", flush=True)
        else:
            attempts = job["attempts"] + 1
            backoff_base = float(db.get_config("backoff_base", "2"))
            db.mark_failed_or_dead(
                job["id"], attempts, job["max_retries"], error, exit_code, backoff_base
            )
            final_state = "dead (moved to DLQ)" if attempts >= job["max_retries"] else "failed, will retry"
            print(f"[worker {worker_id}] job {job['id']} {final_state} (attempt {attempts}): {error}", flush=True)

        # Check the stop flag between jobs -> current job always finishes first.

    print(f"[worker {worker_id}] shutting down gracefully", flush=True)
    sys.exit(0)


if __name__ == "__main__":
    # Allows `python -m queuectl.worker <worker_id>` to be spawned directly.
    wid = sys.argv[1] if len(sys.argv) > 1 else "worker-1"
    run_worker(wid)
