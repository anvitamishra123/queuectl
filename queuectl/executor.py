"""Executes a job's shell command and captures its result."""

import os
import subprocess

from . import db


def execute_command(job_id, command, timeout=None):
    """Run `command` through the shell so that things like missing
    binaries, `sleep`, `echo`, pipes, etc. all behave the way a user
    would expect from a shell. Returns (exit_code, error_message_or_None).

    Both stdout and stderr are captured and written to a per-job log file
    under queuectl_data/job_logs/<job_id>.log for observability (bonus:
    job output logging).
    """
    db.ensure_dirs()
    log_path = os.path.join(db.LOG_DIR, f"{job_id}.log")

    try:
        result = subprocess.run(
            command,
            shell=True,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        with open(log_path, "a") as f:
            f.write(f"--- attempt at {db.now_iso()} ---\n")
            f.write(f"$ {command}\n")
            f.write(f"[exit code: {result.returncode}]\n")
            if result.stdout:
                f.write(f"stdout:\n{result.stdout}\n")
            if result.stderr:
                f.write(f"stderr:\n{result.stderr}\n")

        if result.returncode == 0:
            return 0, None
        else:
            err = (result.stderr or result.stdout or "").strip()
            err = err[-500:]  # keep error field bounded
            return result.returncode, err or f"command exited with code {result.returncode}"

    except subprocess.TimeoutExpired:
        with open(log_path, "a") as f:
            f.write(f"--- attempt at {db.now_iso()} ---\n")
            f.write(f"$ {command}\n")
            f.write("[TIMED OUT]\n")
        return -1, f"job timed out after {timeout}s"

    except Exception as e:
        with open(log_path, "a") as f:
            f.write(f"--- attempt at {db.now_iso()} ---\n")
            f.write(f"$ {command}\n")
            f.write(f"[EXCEPTION: {e}]\n")
        return -1, str(e)
