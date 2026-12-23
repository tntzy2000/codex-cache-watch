import http.client
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from test_engine import NOW, T, header, record, series, uid, usage

import dispatch as d
import probe
import service as s
import slack_dm as sl
import watch


class Mock:
    def __init__(self, action=None):
        self.log = []
        self.action = action

    def post(self, text):
        self.log.append(text)
        if self.action:
            raise self.action
        return "mock-ok"


class Cases(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.src = self.root / "sessions"
        self.src.mkdir()
        self.log = self.src / "rollout-mock.jsonl"
        self.log.write_bytes(header())
        self.db = s.connect(self.root)
        self.addCleanup(self.db.close)
        s.init(self.db)
        self.mock = Mock()
        self.clock = NOW + 10000
        self.tock()

    def tock(self, extra=b"", new=None):
        if new:
            self.clock = new
        with self.log.open("ab") as f:
            f.write(extra)
        with patch.object(s, "now", lambda: self.clock):
            return s.tick(self.db, self.src, self.root / "metrics.prom", slack=True)

    def send(self, f=None):
        return d.deliver_one(self.db, f or (lambda: self.mock), lambda: self.clock)

    def low(self):
        self.tock(series(11, 5), NOW + 16000)

    def test_history_cutover_recovery_and_receipt(self):
        self.tock(series(0, 9))
        self.assertEqual(self.send(), "quiet")
        self.tock(series(11, 4), NOW + 14500)
        self.assertEqual(self.send(), "quiet")
        self.tock(usage(15), NOW + 16000)
        self.assertEqual(self.send(), "sent")
        self.assertNotIn(T, self.mock.log[0])
        self.assertNotIn("http", self.mock.log[0])
        self.assertEqual(self.send(), "quiet")
        self.tock(series(16, 2, r=79000), NOW + 18000)
        self.assertEqual(self.send(), "quiet")
        self.tock(usage(18, r=79000), NOW + 19000)
        self.assertEqual(self.send(), "sent")
        self.assertEqual(self.send(), "quiet")
        self.assertEqual(len(self.mock.log), 2)
        self.tock(series(1900, 6), NOW + 1906000)
        self.assertEqual(self.send(), "sent")

    def test_ambiguous_claim_never_retry(self):
        self.low()
        self.mock.action = TimeoutError()
        self.assertEqual(self.send(), "unknown")
        self.assertEqual(self.send(), "quiet")
        self.tock(series(16, 3, r=79000), NOW + 19000)
        self.assertEqual(self.send(), "quiet")

    def test_crash_before_ack(self):
        self.low()
        e = self.db.execute("select id from episodes where rule!='C'").fetchone()[0]
        with self.db:
            self.db.execute(
                "insert into receipt values (?,'open','claimed',?,1,0,null)",
                (e, self.clock),
            )
        d.recover_uncertain(self.db)
        self.assertEqual(self.send(), "quiet")

    def test_explicit_rejection(self):
        self.low()
        self.mock.action = sl.Reject(10)
        self.assertEqual(self.send(), "retry")
        self.assertEqual(self.send(), "quiet")
        self.mock.action = None
        self.tock(new=self.clock + 61000)
        self.assertEqual(self.send(), "sent")

    def test_recovered_during_auth(self):
        self.low()

        def cross():
            self.tock(series(16, 3, r=79000), NOW + 19000)
            return self.mock

        self.assertEqual(self.send(cross), "quiet")
        self.assertFalse(self.mock.log)

    def test_rolling_only(self):
        self.tock(
            b"".join(usage(11 + i, i=125000, r=0, turn=uid(i + 3)) for i in range(5)),
            NOW + 16000,
        )
        self.assertEqual(s.calculate(self.db, self.clock)["pending_review"], 1)
        self.assertEqual(self.send(), "quiet")

    def test_idle_versus_missing(self):
        self.tock(usage(11), NOW + 13000)
        self.tock(new=NOW + 240000)
        self.assertEqual(s.status(self.db, self.clock)["status"], "idle")
        self.assertEqual(s.calculate(self.db, self.clock)["healthy"], 1)
        self.assertEqual(s.calculate(self.db, self.clock + 46000)["healthy"], 0)
        self.assertEqual(len((self.root / "metrics.prom").read_text().splitlines()), 18)
        self.assertNotIn(T, (self.root / "metrics.prom").read_text())

    def test_wrong_identity(self):
        dest = sl.Destination("TDEMO", "UBOT", "UDEMO", "synthetic")
        with patch.object(
            sl.Client,
            "api",
            return_value=(
                {"team_id": "wrong", "user_id": dest.bot_user, "bot_id": "BDEMO"},
                {"chat:write"},
            ),
        ):
            with self.assertRaises(sl.Reject):
                dest.validated()

    def test_fixed_destination_without_network(self):
        dest = sl.Destination("TDEMO", "UBOT", "UDEMO", "synthetic")
        with patch.object(
            sl.Client,
            "api",
            side_effect=[
                (
                    {"team_id": dest.team, "user_id": dest.bot_user, "bot_id": "BDEMO"},
                    {"chat:write"},
                ),
                ({"channel": "DXYZ", "ts": "1"}, set()),
            ],
        ) as mock:
            client = dest.validated()
            client.post("mock")
            self.assertEqual(mock.call_args.args[1]["channel"], dest.recipient)
            self.assertNotIn("synthetic", repr(dest))

    def test_notification_reenabled(self):
        watch.configure(self.db, None)
        with self.log.open("ab") as f:
            f.write(series(11, 7))
        with patch.object(s, "now", lambda: NOW + 19000):
            s.tick(self.db, self.src, None)
        self.assertEqual(self.send(), "quiet")
        watch.configure(self.db, sl.Destination("TDEMO", "UBOT", "UDEMO", "test"))
        self.tock(new=NOW + 20000)
        self.assertEqual(self.send(), "quiet")
        self.tock(series(21, 4), NOW + 25000)
        self.assertEqual(self.send(), "quiet")
        self.tock(usage(25), NOW + 26000)
        self.assertEqual(self.send(), "sent")
        with self.assertRaises(ValueError):
            watch.configure(self.db, sl.Destination("TDEMO", "UBOT", "UOTHER", "test"))

    def test_probe_does_not_emit_values(self):
        self.assertEqual(probe.scan(self.src)["result"], "no_usage_in_sample")
        self.log.write_bytes(header() + record(NOW, "event_msg", type="token_count"))
        self.assertEqual(probe.scan(self.src)["result"], "token_count_only")
        self.log.write_bytes(header() + usage(1, r=None))
        x = probe.scan(self.src)
        self.assertEqual(x["result"], "incompatible_or_incomplete")
        self.assertEqual(x["missing_or_invalid"], {"cached_input_tokens": 1})
        self.log.write_bytes(header() + usage(1, r=0, turn=None))
        self.assertEqual(probe.scan(self.src)["result"], "totals_only")
        self.log.write_bytes(header() + usage(1, r=0))
        x = probe.scan(self.src)
        self.assertEqual(x["result"], "compatible_sample")
        self.assertNotIn(T, str(x))
        self.assertNotIn("PRIVATE", str(x))
        self.assertNotIn(self.log.name, str(x))

    def test_empty_environment(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError):
                sl.Destination.load()

    def test_view_and_rollover(self):
        self.low()
        t = self.clock
        data = s.view(self.db, {}, t)
        self.assertEqual(data["s"]["n"], 5)
        self.assertEqual(s.review(self.db, t)["totals"]["n"], 5)
        c = s.calculate(self.db, t)
        s.purge(self.db, t + 15 * s.DAY)
        self.assertEqual(
            s.calculate(self.db, t + 15 * s.DAY)["input_tokens_total"],
            c["input_tokens_total"],
        )
        self.assertEqual(self.db.execute("select count(*) from usage").fetchone()[0], 0)

    def test_catch_up_large_record(self):
        self.tock(usage(11, r=79000), NOW + 12000)
        with self.log.open("ab") as f:
            f.write(
                b'{"timestamp":"2000-01-01T00:00:12.000Z","type":"compacted","payload":{"note":"'
                + b"x" * (6 << 20)
                + b'"}}\n'
                + usage(12, r=79000)
            )
        intervals = []
        for _ in range(10):
            before = self.db.execute("SELECT sum(pos) FROM engine_files").fetchone()[0]
            result = self.tock(new=self.clock + 1000)
            after = self.db.execute("SELECT sum(pos) FROM engine_files").fetchone()[0]
            intervals.append(s.poll_seconds(result, after > before))
            if not result["backlog_bytes"]:
                break
        self.assertEqual(intervals[:-1], [1] * 6)
        self.assertEqual(intervals[-1], 10)
        self.assertEqual(self.db.execute("SELECT count(*) FROM usage").fetchone()[0], 2)
        self.assertEqual(s.poll_seconds({"ok": True, "backlog_bytes": 5}, False), 10)
        self.assertEqual(s.poll_seconds({"ok": False, "backlog_bytes": 5}, True), 10)

    def test_local_boundaries(self):
        with s.Server(("127.0.0.1", 0), s.handler(self.root, 0)) as srv:
            port = srv.server_port
            srv.RequestHandlerClass = s.handler(self.root, port)
            threading.Thread(target=srv.serve_forever, daemon=True).start()

            def go(path, headers, method="GET"):
                c = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
                c.request(method, path, headers=headers)
                r = c.getresponse()
                r.read()
                c.close()
                return r.status

            cross = {
                "Sec-Fetch-Site": "cross-site",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-Dest": "document",
            }
            self.assertEqual(go("/", cross), 200)
            self.assertEqual(go("/api/view", cross), 403)
            self.assertEqual(go("/api/mark", cross, "POST"), 403)
            self.assertEqual(go("/api/view", {"Host": "invalid"}), 403)
            self.assertEqual(go("/api/mark", {}, "POST"), 403)
            self.assertEqual(
                go(
                    "/api/mark",
                    {
                        "Origin": "http://127.0.0.1:" + str(port),
                        "X-Cache-Watch": "local",
                    },
                    "POST",
                ),
                200,
            )
            srv.shutdown()


if __name__ == "__main__":
    unittest.main()
