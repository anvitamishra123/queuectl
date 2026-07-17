"""
Minimal end-to-end tests for queuectl.

These tests drive the *actual* CLI (via subprocess, exactly the way a user
would) against a temporary, isolated data directory, and assert on the
resulting job states. This exercises the real SQLite locking / worker
process code paths rather than mocking them.

Run with:  python -m pytest tests/ -v
       or:  python tests/test_basic.py
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest


def run_cli(*args, env):
    result = subprocess.run(
        [sys.executable, "-m", "queuectl", *args],
        capture_output=True, text=True, env=env,
    )
    return result


class QueueCtlTestCase(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="queuectl_test_")
        self.env = os.environ.copy()
        self.env["QUEUECTL_DATA_DIR"] = self.tmpdir
        self.env["QUEUECTL_DB_PATH"] = os.path.join(self.tmpdir, "queuectl.db")
        # make sure the package under test (not any pip-installed copy) is used
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.env["PYTHONPATH"] = repo_root + os.pathsep + self.env.get("PYTHONPATH", "")

    def tearDown(self):
        run_cli("worker", "stop", "--wait", "5", env=self.env)
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _status(self):
        r = run_cli("status", env=self.env)
        return r.stdout

    def _list(self, state=None):
        args = ["list"] if not state else ["list", "--state", state]
        r = run_cli(*args, env=self.env)
        return r.stdout

    # ------------------------------------------------------------ tests --

    def test_01_basic_job_completes(self):
        r = run_cli("enqueue", json.dumps({"id": "ok1", "command": "echo hi"}), env=self.env)
        self.assertEqual(r.returncode, 0, r.stderr)

        r = run_cli("worker", "start", "--count", "1", env=self.env)
        self.assertEqual(r.returncode, 0, r.stderr)
        time.sleep(2)

        self.assertIn("completed", self._list("completed"))
        self.assertIn("ok1", self._list("completed"))

    def test_02_failed_job_retries_then_dlq(self):
        run_cli("config", "set", "max-retries", "2", env=self.env)
        run_cli("config", "set", "backoff-base", "2", env=self.env)
        r = run_cli("enqueue", json.dumps({"id": "bad1", "command": "exit 1", "max_retries": 2}), env=self.env)
        self.assertEqual(r.returncode, 0, r.stderr)

        run_cli("worker", "start", "--count", "1", env=self.env)
        # backoff schedule: 2^1=2s, 2^2=4s -> should be dead well within 10s
        time.sleep(10)

        dlq_out = run_cli("dlq", "list", env=self.env).stdout
        self.assertIn("bad1", dlq_out)

    def test_03_multiple_workers_no_duplicate_processing(self):
        n = 15
        for i in range(n):
            r = run_cli("enqueue", json.dumps({"id": f"m{i}", "command": f"echo {i}"}), env=self.env)
            self.assertEqual(r.returncode, 0)

        run_cli("worker", "start", "--count", "4", env=self.env)
        time.sleep(3)

        completed = self._list("completed")
        for i in range(n):
            self.assertIn(f"m{i}", completed)
        # ensure nothing is stuck in processing (would indicate a stuck lock)
        self.assertNotIn("processing", self._status().split("Active workers")[0].replace("processing   0", ""))

    def test_04_invalid_command_fails_gracefully(self):
        r = run_cli("enqueue", json.dumps({"id": "invalid1", "command": "this_binary_does_not_exist_xyz", "max_retries": 1}), env=self.env)
        self.assertEqual(r.returncode, 0, r.stderr)

        run_cli("worker", "start", "--count", "1", env=self.env)
        time.sleep(3)

        # must not crash the worker/CLI; job should land in dead state
        self.assertIn("invalid1", self._list("dead"))

    def test_05_job_data_survives_restart(self):
        r = run_cli("enqueue", json.dumps({"id": "persist1", "command": "echo persisted"}), env=self.env)
        self.assertEqual(r.returncode, 0)

        # No worker involved -- just verify a fresh CLI invocation (new
        # process, fresh sqlite connection) can still see the job.
        out = self._list()
        self.assertIn("persist1", out)
        self.assertIn("pending", out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
