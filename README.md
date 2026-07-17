# queuectl

A CLI-based background job queue system. Enqueue shell commands as jobs,
run one or more worker processes to execute them, automatically retry
failures with exponential backoff, and route permanently-failing jobs to a
Dead Letter Queue (DLQ) — all backed by persistent SQLite storage so
nothing is lost across restarts.

Built for the Flam Backend Developer Internship assignment.

> 🎥 Demo video: **[ADD YOUR GOOGLE DRIVE LINK HERE]**

---

## 1. Setup Instructions

Requirements: Python 3.8+ (uses only the standard library — no external
dependencies).

```bash
git clone <your-repo-url>
cd queuectl

# Install in editable mode so the `queuectl` command is on your PATH
pip install -e .
```

That's it — `queuectl` is now a global command. All state (SQLite DB, job
output logs, worker PID file) lives in `./queuectl_data/` relative to
wherever you run the command, so it's easy to reset by deleting that
folder. You can override the location with the `QUEUECTL_DATA_DIR`
environment variable.

If you'd rather not install the package, you can also run every command
as `python -m queuectl <...>` from the repo root.

---

## 2. Usage Examples

### Enqueue a job
```bash
$ queuectl enqueue '{"id":"job1","command":"echo Hello World"}'
enqueued job 'job1' (command: 'echo Hello World', max_retries: 3)
```

`id` is optional (a UUID is generated if omitted). `max_retries` is
optional and falls back to the configured default.

### Start workers
```bash
$ queuectl worker start --count 3
started 3 worker(s): worker-a74f9d73, worker-5a932079, worker-1310a715
(worker logs: ./queuectl_data/job_logs/<worker_id>.out.log, job output logs: ./queuectl_data/job_logs/<job_id>.log)
```
Each worker is spawned as an independent, detached OS process (not a
thread), and polls the shared SQLite queue.

### Stop workers gracefully
```bash
$ queuectl worker stop
sent stop signal to worker-a74f9d73 (pid 623)
sent stop signal to worker-5a932079 (pid 624)
sent stop signal to worker-1310a715 (pid 683)
all workers stopped gracefully.
```
A `SIGTERM` is sent to each worker. Workers only check for the stop
signal *between* jobs, so any job currently executing is always allowed
to finish first.

### Check status
```bash
$ queuectl status
Job states:
  pending      2
  processing   1
  completed    14
  failed       0
  dead         1

Active workers: 3
  worker-a74f9d73 (pid 623)
  worker-5a932079 (pid 624)
  worker-1310a715 (pid 683)
```

### List jobs by state
```bash
$ queuectl list --state pending
ID                   STATE        ATTEMPTS  MAX      UPDATED_AT                COMMAND
job5                 pending      0         3        2026-07-17T04:50:57Z      curl https://example.com
```

### DLQ: view and retry permanently failed jobs
```bash
$ queuectl dlq list
ID                   ATTEMPTS  LAST_ERROR                COMMAND
job7                 3         command exited with code 1 flaky_script.sh

$ queuectl dlq retry job7
job 'job7' requeued from DLQ (attempts reset to 0).
```

### Configuration
```bash
$ queuectl config set max-retries 5
config 'max-retries' set to '5'

$ queuectl config set backoff-base 3
config 'backoff-base' set to '3'

$ queuectl config get
max_retries = 5
backoff_base = 3
poll_interval = 1
```
`max-retries` and `backoff-base` are used as the *default* for newly
enqueued jobs / newly attempted retries; `max_retries` can also be set
per-job at enqueue time (it's stored per-job so changing the global
default later doesn't retroactively change already-enqueued jobs).

---

## 3. Architecture Overview

```
queuectl/
├── cli.py        # argparse-based CLI, command dispatch, worker process management
├── db.py          # SQLite schema, config, and atomic job-claim logic
├── executor.py    # runs a job's shell command, captures stdout/stderr
├── worker.py      # single worker's poll → claim → execute → record loop
└── __main__.py    # `python -m queuectl` entrypoint
```

### Job lifecycle

```
pending ──► processing ──► completed
   ▲             │
   │             ▼
   └────────── failed  ──► dead (DLQ, after max_retries exhausted)
   (after backoff delay)
```

| State | Meaning |
|---|---|
| `pending` | Waiting to be picked up (also used for brand-new jobs) |
| `processing` | Currently being executed by a worker |
| `completed` | Exited 0 |
| `failed` | Exited non-zero, retryable, waiting out its backoff delay |
| `dead` | Exhausted `max_retries` — sits in the DLQ until manually retried |

### Data persistence

A single SQLite database (`queuectl_data/queuectl.db`) stores the `jobs`
table and a `config` key/value table. SQLite gives durability across
process restarts for free, and (more importantly) gives multiple worker
**processes** a shared point of serialization to claim jobs safely — see
below.

### Worker model & duplicate-processing prevention

`queuectl worker start --count N` spawns N independent, detached OS
processes (`subprocess.Popen(..., start_new_session=True)`), each running
its own poll loop (`worker.py`). Their PIDs are tracked in
`queuectl_data/workers.pid` so `worker stop` can signal them later.

To claim a job, a worker does **not** do a plain `SELECT` followed by an
`UPDATE` (which would race with other workers). Instead it wraps the
claim in a SQLite `BEGIN IMMEDIATE` transaction:

```sql
BEGIN IMMEDIATE;                 -- acquires SQLite's write lock immediately
SELECT id FROM jobs
  WHERE state IN ('pending','failed')
    AND (next_run_at IS NULL OR next_run_at <= now)
  ORDER BY created_at LIMIT 1;
UPDATE jobs SET state='processing', locked_by=<worker_id> WHERE id=<id>;
COMMIT;
```

`BEGIN IMMEDIATE` acquires SQLite's RESERVED lock up front, so only one
connection (i.e. one worker process) can be inside this select-then-update
block at a time — other workers simply block for a few milliseconds and
retry. This makes claiming atomic *across processes*, not just threads,
which is what actually prevents duplicate execution. This was verified
with an automated test (20 jobs, 5 concurrent workers, each job's command
appends a unique line to a shared file — the output file ends up with
exactly 20 unique lines, no duplicates).

### Retry & exponential backoff

On a non-zero exit, `attempts` is incremented. If `attempts >= max_retries`
the job moves to `dead`. Otherwise it moves to `failed` with
`next_run_at = now + backoff_base ** attempts` seconds, and becomes
eligible for another claim only once that time has passed.

### Graceful shutdown

Each worker installs `SIGTERM`/`SIGINT` handlers that flip an in-memory
flag. The flag is only checked *between* iterations of the poll loop — a
job that's already running (`subprocess.run(...)`, which blocks) always
finishes before the process checks the flag and exits. `worker stop`
sends the signal and then polls (up to `--wait` seconds, default 10) for
the PIDs to actually disappear before reporting success.

### Job execution & output logging

Commands run via `subprocess.run(command, shell=True, ...)` so normal
shell syntax works (`&&`, pipes, `sleep`, etc.) and a missing binary
simply produces a non-zero exit code (127) instead of crashing the
worker. Every attempt's stdout/stderr is appended to
`queuectl_data/job_logs/<job_id>.log` for observability.

---

## 4. Assumptions & Trade-offs

- **SQLite over a message broker.** For a single-machine CLI tool this is
  simpler to set up (zero external services), still gives real
  process-safe locking via `BEGIN IMMEDIATE`, and satisfies the
  persistence requirement directly. It would not be the right choice for
  a distributed, multi-host deployment — that would call for a real
  broker (Redis/RabbitMQ) or a client-server database.
- **Polling, not push.** Workers poll on a configurable interval
  (`poll-interval`, default 1s) rather than being notified of new jobs.
  Simple and robust; the trade-off is up to ~1s of added latency before a
  freshly enqueued job is picked up.
- **`failed` is a transient state**, not something a user manually acts
  on — it represents "retryable, currently waiting out its backoff
  timer." It's queryable via `list --state failed` for visibility, and
  jobs automatically become claimable again once `next_run_at` passes.
- **Worker processes are unmanaged beyond the PID file.** If a worker is
  killed with `SIGKILL` (not `SIGTERM`) while holding a job, that job is
  left in `processing` state forever (no heartbeat/lease-expiry
  mechanism). Given the assignment's scope this was accepted as an edge
  case rather than implementing a full leasing/heartbeat system, but the
  `locked_by` column and `db.py` structure make it straightforward to add
  (e.g., a periodic sweep that resets `processing` jobs whose worker PID
  is no longer alive).
- **Commands run via `shell=True`.** This is a deliberate choice to
  support realistic shell syntax in job commands (matching the examples
  in the spec like `sleep 2`); it does mean job commands are trusted
  input, which is appropriate for an internal job runner but would need
  sandboxing in a multi-tenant setting.
- **`dlq retry` resets `attempts` to 0** and re-applies the currently
  configured `max_retries` behavior on the next failure, rather than
  "remembering" it was already retried before.

---

## 5. Testing Instructions

Automated tests drive the real CLI as subprocesses (not mocks) against an
isolated temp data directory, so they exercise the actual SQLite locking
and worker-process code paths:

```bash
python -m unittest tests.test_basic -v
# or, if pytest is installed:
python -m pytest tests/ -v
```

Covers all 5 scenarios called out in the assignment:
1. Basic job completes successfully
2. Failed job retries with backoff and moves to DLQ
3. Multiple workers process jobs without duplicate execution
4. Invalid commands fail gracefully (no crash, job lands in DLQ)
5. Job data survives a fresh process restart

### Manual smoke test
```bash
rm -rf queuectl_data   # start clean
queuectl enqueue '{"id":"hello","command":"echo hi"}'
queuectl worker start --count 2
queuectl status
queuectl list
queuectl worker stop
```

---

## Bonus features implemented

- **Job output logging** — every attempt's stdout/stderr is captured to
  `queuectl_data/job_logs/<job_id>.log`.
- **Configurable poll interval** in addition to the required retry
  count / backoff base (`queuectl config set poll-interval 0.5`).
- **Per-job `max_retries` override** at enqueue time, falling back to the
  global config default.

## Command reference

| Category | Command | Description |
|---|---|---|
| Enqueue | `queuectl enqueue '<json>'` | Add a new job to the queue |
| Workers | `queuectl worker start --count N` | Start N worker processes |
| Workers | `queuectl worker stop [--wait SECS]` | Stop running workers gracefully |
| Status | `queuectl status` | Job-state summary & active workers |
| List | `queuectl list [--state STATE]` | List jobs, optionally filtered |
| DLQ | `queuectl dlq list` | List permanently-failed jobs |
| DLQ | `queuectl dlq retry <id>` | Requeue a DLQ job |
| Config | `queuectl config set <key> <value>` | Set `max-retries`, `backoff-base`, or `poll-interval` |
| Config | `queuectl config get` | Show current config |
