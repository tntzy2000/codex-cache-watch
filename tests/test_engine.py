"""Offline synthetic tests. All fixtures are created in private temporary directories."""

import json
import os
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock
from uuid import UUID

import engine


def uid(n):
    return str(UUID(int=n, version=4))


def ts(ms):
    return (
        datetime.fromtimestamp(ms / 1000, timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


NOW = 946684800000  # 2000-01-01 00:00:00 UTC
T = uid(1)
U = uid(2)
M = "example-model"


def record(at, kind, **p):
    return (
        json.dumps(dict(timestamp=ts(at), type=kind, payload=p), separators=(",", ":"))
        + "\n"
    ).encode()


def header(thread=T, parent=None, **other):
    return record(
        NOW,
        "session_meta",
        id=thread,
        session_id=uid(3),
        thread_source="subagent" if parent else "user",
        model_provider="example-provider",
        source={"subagent": {"thread_spawn": {"parent_thread_id": parent}}},
        base_instructions="PRIVATE_HEADER",
        **other,
    )


def usage(
    j,
    i=80000,
    r=5000,
    thread=T,
    turn=U,
    model=M,
    at=None,
    rid=None,
    cum=None,
    write=0,
    output=100,
    **other,
):
    return record(
        NOW + j * 1000 if at is None else at,
        "token_usage_record",
        thread_id=thread,
        turn_id=turn,
        root_turn_id=turn,
        model=model,
        response_id=rid or ("resp_" + str(j)),
        thread_token_usage={"total_tokens": cum},
        usage={
            "input_tokens": i,
            "cached_input_tokens": r,
            "cache_write_input_tokens": write,
            "output_tokens": output,
            "total_tokens": i + output,
        },
        tool_output="PRIVATE_TOOL",
        **other,
    )


def series(start, n, **opts):
    return b"".join(usage(j, **opts) for j in range(start, start + n))


class Case(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.src = self.base / "sessions"
        self.src.mkdir()
        self.log = self.src / "rollout-test.jsonl"
        self.reopen()

    def reopen(self):
        self.db = sqlite3.connect(self.base / "db")
        self.addCleanup(self.db.close)

    def tick(self, now=NOW + 60000, live=NOW):
        return engine.tick(self.db, self.src, live, now)

    def sql(self, sql):
        return list(self.db.execute(sql))

    def first(self, sql):
        return self.sql(sql)[0]

    def append(self, data):
        with self.log.open("ab") as f:
            f.write(data)

    def test_A_recovery_and_restart(self):
        self.log.write_bytes(header() + series(0, 5))
        self.assertEqual(self.tick()["opened"], 1)
        e = self.first("select * from episodes")
        self.assertEqual(
            (e["rule"], e["notify"], e["opened_ms"], e["inp"]),
            ("A", 1, NOW + 4000, 240000),
        )
        self.db.close()
        self.reopen()
        self.assertEqual(self.tick()["bytes"], 0)
        self.append(series(5, 2, r=64000))
        self.assertEqual(self.tick()["closed"], 0)
        self.assertEqual(self.tick(NOW + 180000)["status"], "stale")
        self.assertIsNone(self.first("select closed_ms from episodes")[0])
        self.append(usage(7, r=64000))
        self.assertEqual(self.tick(NOW + 181000)["closed"], 1)
        self.assertEqual(self.first("select closed_ms from episodes")[0], NOW + 7000)
        self.append(series(8, 4))
        self.tick()
        self.assertEqual(len(self.sql("select * from episodes where rule!='C'")), 1)
        self.assertIsNone(
            self.first("select closed_ms from episodes where rule!='C'")[0]
        )

    def test_no_data_error(self):
        self.assertEqual(self.tick()["status"], "idle")
        self.src.rmdir()
        result = self.tick(NOW + 80000)
        self.assertEqual(result["status"], "error")
        self.assertEqual(result["last_success_ms"], NOW + 60000)

    def test_atomic_rollback(self):
        self.log.write_bytes(header() + series(0, 5))
        with mock.patch.object(engine._Ledger, "save", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                self.tick()
        self.assertEqual(len(self.sql("select * from usage")), 0)
        self.assertEqual(len(self.sql("select * from engine_files")), 0)
        self.assertEqual(self.tick()["inserted"], 5)

    def test_split_rotation_copy_and_conflict(self):
        data = usage(0)
        self.log.write_bytes(header() + data[:-2])
        self.assertEqual(self.tick()["partial"], 1)
        self.append(data[-2:] + usage(1))
        self.assertEqual(self.tick()["inserted"], 2)
        self.log.rename(self.src / "rollout-archive.jsonl")
        self.log.write_bytes(header() + data + usage(2))
        self.assertEqual(self.tick()["inserted"], 1)
        self.log.write_bytes(header() + usage(3))
        self.assertEqual(self.tick()["rotations"], 1)
        self.log.write_bytes(header() + usage(4))
        self.assertEqual(self.tick()["inserted"], 1)
        self.append(usage(4, r=0) + usage(6, thread=uid(7)))
        self.tick()
        self.assertEqual(self.first("select count(*) from usage")[0], 5)
        self.assertEqual(
            {z[0] for z in self.sql("select kind from quality")},
            {"conflicting_id", "unconfirmed_copy"},
        )

    def test_B_and_C(self):
        self.log.write_bytes(
            header()
            + b"".join(usage(j, i=60000 + j * 10000, r=36000) for j in range(7))
        )
        self.tick()
        self.assertEqual(
            tuple(self.first("select rule,notify from episodes")), ("B", 1)
        )
        self.append(
            b"".join(usage(j, i=100000, r=0, turn=uid(j)) for j in range(7, 14))
        )
        self.tick()
        self.assertEqual(self.first("select notify from episodes where rule='C'")[0], 0)
        self.append(series(14, 3, i=100000, r=90000))
        self.assertEqual(self.tick()["closed"], 2)

    def test_merged_compactions(self):
        flat = (40000, 60000, 80000, 100000, 120000, 140000, 160000)
        self.log.write_bytes(
            header() + b"".join(usage(j, i, r=8000) for j, i in enumerate(flat))
        )
        self.append(
            record(NOW + 7200, "compacted", summary="PRIVATE_SUMMARY")
            + record(
                NOW + 7300,
                "event_msg",
                type="item_completed",
                item={"type": "ContextCompaction"},
            )
        )
        self.append(b"".join(usage(j, i, r=8000) for j, i in enumerate(flat, 8)))
        self.tick()
        self.assertEqual(len(self.sql("select * from markers")), 1)
        self.assertEqual(self.first("select sum(warm) from usage")[0], 4)
        self.assertEqual(
            [
                tuple(x)
                for x in self.sql("select rule,notify from episodes where rule!='C'")
            ],
            [("AB", 1)],
        )

    def test_cross_model_child(self):
        self.log.write_bytes(header() + series(0, 4) + series(4, 3, model="m2"))
        child = uid(33)
        (self.src / "rollout-child.jsonl").write_bytes(
            header(thread=child, parent=T) + series(7, 5, thread=child)
        )
        self.tick()
        self.assertEqual(self.first("select thread from episodes")[0], child)
        self.assertEqual(
            self.first("select parent from usage where source='subagent'")[0], T
        )
        self.append(series(12, 4, r=75000))
        self.assertEqual(self.tick()["closed"], 0)

    def test_rollback_gates(self):
        self.log.write_bytes(header() + series(0, 5))
        self.tick(live=NOW + 1)
        self.assertFalse(self.sql("select * from episodes where notify=1"))

    def _activation(self, old_read):
        self.log.write_bytes(header() + series(0, 7, i=68000, r=old_read))
        self.tick(NOW + 6900, 2**60)
        self.assertFalse(self.sql("select * from episodes where notify=1"))
        self.append(
            b"".join(usage(j, i=100000 + (j - 7) * 7000, r=7600) for j in range(7, 11))
        )
        self.tick(NOW + 11000, NOW + 6900)
        self.assertFalse(self.sql("select * from episodes where notify=1"))
        self.db.close()
        self.reopen()
        self.append(
            b"".join(usage(j, i=100000 + (j - 7) * 7000, r=7600) for j in range(11, 19))
        )
        self.tick(NOW + 20000, NOW + 6900)
        self.assertEqual(
            [e[0] for e in self.sql("select opened_ms from episodes where notify=1")],
            [NOW + 11000],
        )
        self.append(series(19, 3, i=180000, r=150000))
        self.tick(NOW + 22000, NOW + 6900)
        self.append(series(1900, 5))
        self.tick(NOW + 1910000, NOW + 6900)
        self.assertEqual(len(self.sql("select * from episodes where notify=1")), 2)

    def test_activation_normal(self):
        self._activation(65000)

    def test_activation_continued(self):
        self._activation(7600)

    def test_history(self):
        self.log.write_bytes(header() + series(0, 5))
        self.tick(now=NOW + 124001)
        self.assertEqual(self.first("select notify from episodes")[0], 0)

    def test_eligibility(self):
        self.log.write_bytes(
            header()
            + series(0, 2)
            + series(2, 4, r=16000)
            + usage(6, r=None)
            + series(7, 3)
        )
        self.append(
            usage(10, write=None, model="bad/label")
            + usage(11, turn="invalid-id")
            + usage(12, thread="not-uuid")
        )
        self.tick()
        self.assertFalse(self.sql("select * from episodes where rule!='C'"))
        self.assertEqual(self.first("select count(*) from usage")[0], 11)
        self.assertEqual(
            self.first("select count(*) from usage where write is null")[0], 1
        )
        self.assertEqual(
            self.first("select count(*) from usage where model is null")[0], 1
        )

    def test_privacy(self):
        self.log.write_bytes(
            header()
            + record(NOW, "response_item", type="message", text="PRIVATE_MESSAGE")
            + record(
                NOW, "event_msg", type="task_complete", turn_id=U, body="PRIVATE_BODY"
            )
            + usage(0)
        )
        loads = json.loads

        def check(data, *args, **kwargs):
            self.assertNotIn("PRIVATE", str(data))
            return loads(data, *args, **kwargs)

        with mock.patch.object(engine.json, "loads", side_effect=check):
            self.tick()
        self.assertEqual(
            tuple(self.first("select turn,kind from markers")), (U, "task_complete")
        )
        dump = "\n".join(self.db.iterdump())
        for term in ("PRIVATE", self.log.name, "resp_0"):
            self.assertNotIn(term, dump)

    def test_fairness(self):
        for i in range(4):
            (self.src / f"rollout-{i}.jsonl").write_bytes(
                header(uid(i + 1)) + usage(i, thread=uid(i + 1))
            )
        with mock.patch.object(engine, "MAX_FILES", 1):
            for j in range(5):
                self.tick()
                self.append((header() if j == 0 else b"") + usage(j + 10))
            self.assertEqual(
                self.first("select count(distinct thread) from usage")[0], 4
            )

    def test_old_days_and_disappeared(self):
        d = self.src / "1999" / "09" / "01"
        d.mkdir(parents=True)
        p = d / "rollout-old.jsonl"
        p.write_bytes(header())
        os.utime(p, (0, 0))
        self.tick()
        with p.open("ab") as f:
            f.write(usage(0))
        got = 0
        for j in range(6):
            got += self.tick()["inserted"]
        self.assertEqual(got, 1)
        with p.open("ab") as f:
            f.write(usage(1)[:-1])
        self.assertEqual(self.tick()["partial"], 1)
        p.unlink()
        result = self.tick()
        self.assertEqual((result["partial"], result["invalid"]), (0, 1))

    def test_recovery_boundary(self):
        self.log.write_bytes(header() + series(0, 5) + series(5, 2, r=70000))
        self.tick()
        self.append(usage(7, r=None) + series(8, 2, r=70000))
        self.assertEqual(self.tick()["closed"], 0)
        self.append(usage(10, r=70000))
        self.assertEqual(self.tick()["closed"], 1)

    def test_sparse_tail_and_restart(self):
        d = self.src / "1999" / "10" / "01"
        d.mkdir(parents=True)
        self.log = d / f"rollout-1999-10-01T00-00-00-{T}_{uid(7)}.jsonl"
        with self.log.open("wb") as f:
            f.write(header())
            f.seek(64 * engine.MIB)
            f.write(b"\n" + usage(5))
        seen = 0
        for j in range(12):
            stats = self.tick()
            seen += stats["bytes"]
            if not stats["backlog_bytes"]:
                break
            self.db.close()
            self.reopen()
        self.assertLess(seen, 9 * engine.MIB)
        self.assertEqual(self.first("select thread from usage")[0], T)
        self.append(usage(6, at=NOW + 6 * 24 * engine.HOUR))
        self.assertEqual(self.tick(NOW + 6 * 24 * engine.HOUR)["inserted"], 1)
        self.assertEqual(self.first("select count(*) from usage")[0], 2)

    def test_counter_only_is_unknown(self):
        self.log.write_bytes(
            header()
            + record(
                NOW,
                "event_msg",
                type="token_count",
                info={"total_token_usage": {"input_tokens": 40000}},
            )
        )
        stats = self.tick()
        self.assertEqual((stats["inserted"], stats["last_event_ms"]), (0, None))
        self.assertEqual(self.first("SELECT sum(read) FROM usage")[0], None)
        self.assertFalse(self.sql("SELECT * FROM episodes"))

    def test_missing_read_and_write_are_not_zero(self):
        self.log.write_bytes(header() + usage(0, r=None) + usage(1, r=0, write=None))
        result = self.tick()
        self.assertEqual((result["inserted"], result["invalid"]), (1, 2))
        self.assertEqual(tuple(self.first("SELECT read,write FROM usage")), (0, None))
        self.assertEqual(
            {q[0] for q in self.sql("SELECT kind FROM quality")},
            {"invalid_usage", "unknown_write"},
        )

    def test_synthetic_weighted_ratio_and_cumulative_check(self):
        self.log.write_bytes(
            header()
            + usage(0, i=1000, r=0, cum=1100)
            + usage(1, i=9000, r=8000, cum=10200)
            + usage(2, i=10000, r=9000, cum=20500)
        )
        self.tick()
        self.assertEqual(
            tuple(self.first("SELECT sum(inp),sum(read),sum(out) FROM usage")),
            (20000, 17000, 300),
        )
        self.assertEqual(
            [r[0] for r in self.sql("SELECT delta_ok FROM usage ORDER BY at_ms")],
            [None, 1, 0],
        )
        self.assertEqual(
            self.first("SELECT kind FROM quality")[0], "cumulative_mismatch"
        )

    def test_source_link_is_rejected(self):
        self.log.write_bytes(header() + usage(0))
        root = self.src
        self.src = self.base / "alias"
        self.src.symlink_to(root, target_is_directory=True)
        stats = self.tick()
        self.assertEqual((stats["status"], stats["inserted"]), ("error", 0))

    def test_file_and_date_links_are_ignored(self):
        other = self.base / "other"
        other.mkdir()
        target = other / "rollout-outside.jsonl"
        target.write_bytes(header() + usage(0))
        self.log.symlink_to(target)
        (self.src / "2000").symlink_to(other, target_is_directory=True)
        stats = self.tick()
        self.assertEqual((stats["files"], stats["inserted"]), (0, 0))
        self.assertFalse(self.sql("SELECT * FROM usage"))

    def test_link_swap_at_open_is_rejected(self):
        self.log.write_bytes(header() + usage(0))
        outside = self.base / "outside.jsonl"
        outside.write_bytes(header() + usage(1))
        original = os.open

        def swap(path, flags, *args, **kwargs):
            if Path(path).name == self.log.name:
                self.log.unlink()
                self.log.symlink_to(outside)
            return original(path, flags, *args, **kwargs)

        with mock.patch.object(engine.os, "open", side_effect=swap):
            result = self.tick()
        self.assertEqual((result["status"], result["inserted"]), ("error", 0))


if __name__ == "__main__":
    unittest.main()
