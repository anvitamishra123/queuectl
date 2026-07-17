import argparse
import json
import os
import signal
import subprocess
import sys
import time
import uuid

from . import db
from .worker import run_worker


# --------------------------------------------------------------- pidfile --

def _read_pidfile():
    if not os.path.exists(db.PID_FILE):
        return []
    try:
        with open(db.PID_FILE) as f:
            return json.load(f)
    except (json.JSONDecodeError, OSError):
        return []


def _write_pidfile(entries):
    db.ensure_dirs()
    with open(db.PID_FILE, "w") as f:
        json.dump(entries, f, indent=2)


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


# ---------------------------------------------------------------- enqueue --

def cmd_enqueue(args):
    try:
        payload = json.loads(args.job_json)
    except json.JSONDecodeError as e:
        print(f"error: invalid JSON for job: {e}", file=sys.stderr)
        sys.exit(1)

    command = payload.get("command")
    if not command:
        print("error: job JSON must include a 'command' field", file=sys.stderr)
        sys.exit(1)

    job_id = payload.get("id") or str(uuid.uuid4())
    if db.job_exists(job_id):
        print(f"error: a job with id '{job_id}' already exists", file=sys.stderr)
        sys.exit(1)

    default_retries = int(db.get_config("max_retries", "3"))
    max_retries = int(payload.get("max_retries", default_retries))

    db.insert_job(job_id, command, max_retries)
    print(f"enqueued job '{job_id}' (command: {command!r}, max_retries: {max_retries})")


# ----------------------------------------------------------------- worker --

def cmd_worker_start(args):
    entries = [e for e in _read_pidfile() if _pid_alive(e["pid"])]
    if entries:
        print(f"note: {len(entries)} worker(s) already running.")

    started = []
    for i in range(args.count):
        worker_id = f"worker-{uuid.uuid4().hex[:8]}"
        # Spawn a fully detached background process running this same
        # package's internal 'worker-run' command.
        proc = subprocess.Popen(
            [sys.executable, "-m", "queuectl", "worker-run", "--id", worker_id],
            stdout=open(os.path.join(db.LOG_DIR if os.path.isdir(db.LOG_DIR) else _mkdirs_and_return_logdir(), f"{worker_id}.out.log"), "a"),
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
        entries.append({"worker_id": worker_id, "pid": proc.pid})
        started.append(worker_id)

    _write_pidfile(entries)
    print(f"started {len(started)} worker(s): {', '.join(started)}")
    print(f"(worker logs: {db.LOG_DIR}/<worker_id>.out.log, job output logs: {db.LOG_DIR}/<job_id>.log)")


def _mkdirs_and_return_logdir():
    db.ensure_dirs()
    return db.LOG_DIR


def cmd_worker_stop(args):
    entries = _read_pidfile()
    alive = [e for e in entries if _pid_alive(e["pid"])]
    if not alive:
        print("no running workers found.")
        _write_pidfile([])
        return

    for e in alive:
        try:
            os.kill(e["pid"], signal.SIGTERM)
            print(f"sent stop signal to {e['worker_id']} (pid {e['pid']})")
        except OSError as ex:
            print(f"could not signal {e['worker_id']} (pid {e['pid']}): {ex}")

    # Wait (briefly) for graceful exit -- workers finish their current job
    # before exiting, so this can take a moment if a long job is running.
    deadline = time.time() + args.wait
    remaining = alive
    while time.time() < deadline:
        remaining = [e for e in remaining if _pid_alive(e["pid"])]
        if not remaining:
            break
        time.sleep(0.3)

    if remaining:
        print(f"{len(remaining)} worker(s) still shutting down (finishing current job)."
              f" They will exit on their own; re-run 'worker stop' if needed.")
        still_running_ids = {e["worker_id"] for e in remaining}
        _write_pidfile([e for e in entries if e["worker_id"] in still_running_ids])
    else:
        print("all workers stopped gracefully.")
        _write_pidfile([])


def cmd_worker_run(args):
    # Internal command used by spawned worker processes.
    run_worker(args.id, timeout=args.timeout)


# ----------------------------------------------------------------- status --

def cmd_status(args):
    counts = db.status_summary()
    entries = [e for e in _read_pidfile() if _pid_alive(e["pid"])]
    print("Job states:")
    for state in ("pending", "processing", "completed", "failed", "dead"):
        print(f"  {state:<12} {counts.get(state, 0)}")
    print(f"\nActive workers: {len(entries)}")
    for e in entries:
        print(f"  {e['worker_id']} (pid {e['pid']})")


def cmd_list(args):
    jobs = db.list_jobs(state=args.state)
    if not jobs:
        print("no jobs found." if not args.state else f"no jobs in state '{args.state}'.")
        return
    fmt = "{:<20} {:<12} {:<9} {:<8} {:<25} {}"
    print(fmt.format("ID", "STATE", "ATTEMPTS", "MAX", "UPDATED_AT", "COMMAND"))
    for j in jobs:
        print(fmt.format(
            j["id"][:20], j["state"], j["attempts"], j["max_retries"],
            j["updated_at"], j["command"][:60],
        ))


# -------------------------------------------------------------------- dlq --

def cmd_dlq_list(args):
    jobs = db.list_jobs(state="dead")
    if not jobs:
        print("DLQ is empty.")
        return
    fmt = "{:<20} {:<9} {:<25} {}"
    print(fmt.format("ID", "ATTEMPTS", "LAST_ERROR", "COMMAND"))
    for j in jobs:
        err = (j["last_error"] or "")[:40]
        print(fmt.format(j["id"][:20], j["attempts"], err, j["command"][:60]))


def cmd_dlq_retry(args):
    job = db.get_job(args.job_id)
    if job is None:
        print(f"error: no such job '{args.job_id}'", file=sys.stderr)
        sys.exit(1)
    if job["state"] != "dead":
        print(f"error: job '{args.job_id}' is not in the DLQ (state: {job['state']})", file=sys.stderr)
        sys.exit(1)
    db.requeue_from_dlq(args.job_id)
    print(f"job '{args.job_id}' requeued from DLQ (attempts reset to 0).")


# ------------------------------------------------------------------ config --

def cmd_config_set(args):
    key_map = {
        "max-retries": "max_retries",
        "backoff-base": "backoff_base",
        "poll-interval": "poll_interval",
    }
    internal_key = key_map.get(args.key)
    if internal_key is None:
        print(f"error: unknown config key '{args.key}'. valid keys: {', '.join(key_map)}", file=sys.stderr)
        sys.exit(1)
    db.set_config(internal_key, args.value)
    print(f"config '{args.key}' set to '{args.value}'")


def cmd_config_get(args):
    cfg = db.all_config()
    for k, v in cfg.items():
        print(f"{k.replace('_', '-')} = {v}")


# --------------------------------------------------------------------- cli --

def build_parser():
    parser = argparse.ArgumentParser(
        prog="queuectl",
        description="queuectl - a CLI-based background job queue with retries, "
                     "exponential backoff, and a Dead Letter Queue.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_enqueue = sub.add_parser("enqueue", help="Add a new job to the queue")
    p_enqueue.add_argument("job_json", help="Job definition as JSON, e.g. '{\"id\":\"job1\",\"command\":\"sleep 2\"}'")
    p_enqueue.set_defaults(func=cmd_enqueue)

    p_worker = sub.add_parser("worker", help="Manage worker processes")
    worker_sub = p_worker.add_subparsers(dest="worker_command", required=True)

    p_wstart = worker_sub.add_parser("start", help="Start one or more workers")
    p_wstart.add_argument("--count", type=int, default=1, help="Number of worker processes to start")
    p_wstart.set_defaults(func=cmd_worker_start)

    p_wstop = worker_sub.add_parser("stop", help="Stop running workers gracefully")
    p_wstop.add_argument("--wait", type=float, default=10.0, help="Seconds to wait for graceful shutdown")
    p_wstop.set_defaults(func=cmd_worker_stop)

    # internal, used by spawned processes -- not part of the public
    # command surface but harmless to expose.
    p_wrun = sub.add_parser("worker-run", help=argparse.SUPPRESS)
    p_wrun.add_argument("--id", required=True)
    p_wrun.add_argument("--timeout", type=float, default=None, help="Per-job timeout in seconds")
    p_wrun.set_defaults(func=cmd_worker_run)

    p_status = sub.add_parser("status", help="Show summary of all job states & active workers")
    p_status.set_defaults(func=cmd_status)

    p_list = sub.add_parser("list", help="List jobs by state")
    p_list.add_argument("--state", choices=["pending", "processing", "completed", "failed", "dead"], default=None)
    p_list.set_defaults(func=cmd_list)

    p_dlq = sub.add_parser("dlq", help="View or retry Dead Letter Queue jobs")
    dlq_sub = p_dlq.add_subparsers(dest="dlq_command", required=True)
    p_dlq_list = dlq_sub.add_parser("list", help="List jobs in the DLQ")
    p_dlq_list.set_defaults(func=cmd_dlq_list)
    p_dlq_retry = dlq_sub.add_parser("retry", help="Requeue a DLQ job")
    p_dlq_retry.add_argument("job_id")
    p_dlq_retry.set_defaults(func=cmd_dlq_retry)

    p_config = sub.add_parser("config", help="Manage configuration (retry count, backoff base, etc.)")
    config_sub = p_config.add_subparsers(dest="config_command", required=True)
    p_cset = config_sub.add_parser("set", help="Set a config value")
    p_cset.add_argument("key", help="e.g. max-retries, backoff-base, poll-interval")
    p_cset.add_argument("value")
    p_cset.set_defaults(func=cmd_config_set)
    p_cget = config_sub.add_parser("get", help="Show current config values")
    p_cget.set_defaults(func=cmd_config_get)

    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
