"""Exercise the public CLI in an empty home using only generated data."""

import http.client
import json
import os
import select
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from urllib.parse import urlsplit

import demo

SCRIPT = Path(__file__).resolve().parents[1] / "watch.py"


class Commands(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.env = {
            "HOME": str(self.root),
            "TMPDIR": str(self.root),
            "PYTHONNOUSERSITE": "1",
            "PATH": os.defpath,
        }
        self.cmd = [sys.executable, "-B", str(SCRIPT)]

    def command(self, *args, fail=False):
        proc = subprocess.run(
            [*self.cmd, *args],
            cwd=self.root,
            env=self.env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        if fail:
            self.assertNotEqual(proc.returncode, 0)
        else:
            self.assertEqual(proc.returncode, 0, proc.stderr)
        return proc.stdout

    def start(self, *args):
        proc = subprocess.Popen(
            [*self.cmd, *args],
            cwd=self.root,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(self.stop, proc)
        self.assertTrue(select.select([proc.stdout], [], [], 10)[0])
        line = proc.stdout.readline()
        self.assertRegex(line, r"^http://127\.0\.0\.1:\d+/$")
        port = urlsplit(line).port
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            conn.request("GET", "/api/view")
            reply = conn.getresponse()
            self.assertEqual(reply.status, 200)
            return proc, json.loads(reply.read())
        finally:
            conn.close()

    def stop(self, proc):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=6)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        proc.stdout.close()
        proc.stderr.close()

    def test_demo(self):
        # No flags implies demonstration. Optional outputs are forbidden.
        p, x = self.start()
        self.assertTrue(x["demo"])
        self.assertFalse(x["slack"] or x["metrics"])
        self.assertEqual((x["s"]["n"], x["s"]["i"], x["s"]["r"]), (14, 1152000, 234000))
        self.assertEqual((len(x["threads"]), len(x["marks"])), (2, 2))
        self.assertEqual(x["s"]["known"], 0)
        self.assertEqual({e["rule"] for e in x["episodes"]}, {"AB", "C"})
        self.stop(p)
        self.assertEqual(p.returncode, 0)
        self.assertFalse(any(self.root.glob("cache-watch-*")))
        self.command("demo", "--slack", fail=True)

    def test_live_shape_simulated(self):
        logs = self.root / "input"
        logs.mkdir()
        demo.populate(logs, round(time.time() * 1000))
        state = self.root / "data"
        metrics = self.root / "text"
        args = ("run", "--source", logs, "--state", state, "--metrics-dir", metrics)
        x = json.loads(self.command("probe", "--source", logs))
        self.assertEqual(x["result"], "compatible_sample")
        self.assertEqual(x["counts"]["classifiable"], 14)
        self.command(*args, "--slack", fail=True)
        p, x = self.start(*args)
        self.assertTrue(x["metrics"])
        self.assertFalse(x["slack"] or x["demo"])
        self.assertEqual(x["s"]["n"], 14)
        self.assertEqual(
            len((metrics / "codex_cache.prom").read_text().splitlines()), 18
        )
        self.assertEqual((state / "state.sqlite").stat().st_mode & 0o077, 0)
        self.command(*args, fail=True)
        self.command("mark", "--state", state)
        self.assertEqual(
            json.loads(self.command("status", "--state", state))["metrics"][
                "responses_total"
            ],
            14,
        )
        self.assertFalse(
            json.loads(self.command("review", "--state", state))["delivery"]
        )
        self.stop(p)
        p2, x2 = self.start(*args)
        self.assertEqual(x2["activated"], x["activated"])
        self.assertEqual(x2["s"]["n"], 14)
        self.assertEqual(len(x2["marks"]), 1)
        self.stop(p2)
        other = self.root / "other"
        other.mkdir()
        self.command("run", "--source", other, "--state", state, fail=True)

    def test_reject_untrusted_outputs(self):
        source = self.root / "input"
        source.mkdir()
        target = self.root / "output"
        target.mkdir()
        (target / "other").write_text("keep")
        self.command("run", "--source", source, "--state", target, fail=True)
        self.assertEqual((target / "other").read_text(), "keep")
        self.command("run", "--source", source, "--state", source / "nested", fail=True)
        self.assertFalse((source / "nested").exists())
        link = self.root / "link"
        link.symlink_to(source)
        self.command("probe", "--source", link, fail=True)
