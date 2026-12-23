"""Local Codex cache telemetry. Python 3.11+, no network and no message decoding.

Call tick on a private, dedicated, single-writer connection. Times are Unix ms.
Only accepted usage records enter the ledger. Rule C is silent.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import stat
from datetime import datetime
from pathlib import Path
from uuid import UUID

MIB = 1 << 20
MAX_LINE = MIB
MAX_TICK = 16 * MIB
MAX_FILE = 2 * MIB
MAX_FILES = 64
MAX_STATS = 4096
BOOT_TAIL = 8 * MIB
HOUR = 3_600_000
FRESH = 120_000

SCHEMA = """
CREATE TABLE IF NOT EXISTS usage(
 at_ms INTEGER NOT NULL, thread TEXT NOT NULL, session TEXT, turn TEXT, model TEXT,
 inp INTEGER NOT NULL, read INTEGER NOT NULL, write INTEGER, out INTEGER NOT NULL,
 rid TEXT PRIMARY KEY, provider TEXT, parent TEXT, source TEXT NOT NULL, root_turn TEXT,
 reasoning INTEGER, total INTEGER NOT NULL, observed_ms INTEGER NOT NULL,
 boundary TEXT, warm INTEGER NOT NULL, delta_ok INTEGER);
CREATE INDEX IF NOT EXISTS usage_time ON usage(at_ms);
CREATE INDEX IF NOT EXISTS usage_thread ON usage(thread,model,provider,at_ms);
CREATE TABLE IF NOT EXISTS episodes(
 id TEXT PRIMARY KEY, thread TEXT NOT NULL, model TEXT NOT NULL,
 rule TEXT NOT NULL CHECK(rule IN ('A','B','AB','C')), opened_ms INTEGER NOT NULL,
 closed_ms INTEGER, notify INTEGER NOT NULL CHECK(notify=0 OR (rule!='C' AND notify=1)),
 inp INTEGER NOT NULL, read INTEGER NOT NULL, last_ms INTEGER NOT NULL,
 hits INTEGER NOT NULL, provider TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS episode_lookup ON episodes(thread,model,provider,opened_ms);
CREATE TABLE IF NOT EXISTS quality(at_ms INTEGER NOT NULL, thread TEXT, kind TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS markers(at_ms INTEGER NOT NULL, thread TEXT, turn TEXT, kind TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS marker_lookup ON markers(thread,kind,at_ms);
CREATE TABLE IF NOT EXISTS engine_health(id INTEGER PRIMARY KEY, now_ms INTEGER,
 last_success_ms INTEGER, last_event_ms INTEGER, status TEXT, backlog_bytes INTEGER,
 errors INTEGER, invalid INTEGER);
CREATE TABLE IF NOT EXISTS engine_scanner(id INTEGER PRIMARY KEY, start_ms INTEGER,
 step INTEGER, rotation INTEGER);
CREATE TABLE IF NOT EXISTS engine_hot(key TEXT PRIMARY KEY, touch_ms INTEGER);
CREATE TABLE IF NOT EXISTS engine_files(key TEXT PRIMARY KEY, stamp TEXT, pos INTEGER,
 size INTEGER, mtime INTEGER, guard TEXT, meta TEXT, dropping INTEGER, partial INTEGER,
 checked INTEGER, queued INTEGER, touch_ms INTEGER);
CREATE TABLE IF NOT EXISTS engine_streams(thread TEXT PRIMARY KEY, at_ms INTEGER,
 state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS engine_orphans(rid TEXT PRIMARY KEY, at_ms INTEGER);
"""


def init(conn):
    conn.row_factory = sqlite3.Row
    for statement in SCHEMA.split(";"):
        if statement.strip():
            conn.execute(statement)


# Decode only the small set of named scalars below. All remaining
# values (including instructions, tools and item bodies) are skipped as bytes.
HEADER = re.compile(
    rb'^\{\s*"timestamp"\s*:\s*"([0-9TZ:.+\-]{10,48})"\s*,\s*(?:"ordinal"\s*:\s*\d+\s*,\s*)?"type"\s*:\s*"([a-z_]+)"\s*,\s*"payload"\s*:\s*'
)
TAG = re.compile(rb'^\{\s*"type"\s*:\s*"([a-z_]+)"')
MARK = re.compile(rb'["\\]')
SRC = {"user", "subagent", "agent_created_thread", "guardian_review", "automation"}
FAIL = {
    "context_compacted",
    "task_aborted",
    "turn_aborted",
    "task_failed",
    "stream_error",
    "error",
    "retry",
    "turn_failed",
}
META = {
    k: None
    for k in (
        b"id",
        b"parent_thread_id",
        b"session_id",
        b"thread_source",
        b"model_provider",
    )
}
META[b"source"] = {b"subagent": {b"thread_spawn": {b"parent_thread_id": None}}}
USAGE = {
    k: None
    for k in (b"thread_id", b"turn_id", b"root_turn_id", b"model", b"response_id")
}
USAGE[b"usage"] = {
    k: int
    for k in (
        b"input_tokens",
        b"cached_input_tokens",
        b"cache_write_input_tokens",
        b"output_tokens",
        b"reasoning_output_tokens",
        b"total_tokens",
    )
}
USAGE[b"thread_token_usage"] = {b"total_tokens": int}
EVENT = {b"type": None, b"turn_id": None, b"thread_id": None, b"item": {b"type": None}}


def _skip(raw, at):
    while raw[at] in b" \t\r\n":
        at += 1
    return at


def _string(raw, at):
    i = at + 1
    while m := MARK.search(raw, i):
        if m[0] == b'"':
            return m.end()
        i = m.end() + 1
    raise ValueError


def _end(raw, at):
    if raw[at] == 34:
        return _string(raw, at)
    if raw[at] not in (123, 91):
        while raw[at] not in b",]} \t\r\n":
            at += 1
        return at
    stack = []
    while True:
        char = raw[at]
        if char == 34:
            at = _string(raw, at)
            continue
        if char in (123, 91):
            stack.append(char + 2)
            if len(stack) > 128:
                raise ValueError
        if char in (125, 93):
            if stack.pop() != char:
                raise ValueError
            if not stack:
                return at + 1
        at += 1


def _select(raw, at, fields):
    if raw[at] != 123:
        raise ValueError
    at = _skip(raw, at + 1)
    selected = {}
    while raw[at] != 125:
        if raw[at] != 34:
            raise ValueError
        end = _string(raw, at)
        key = raw[at + 1 : end - 1]
        at = _skip(raw, end)
        if raw[at] != 58:
            raise ValueError
        start = _skip(raw, at + 1)
        end = _end(raw, start)
        if key in fields:
            name = key.decode("ascii")
            if name in selected:
                raise ValueError
            kind = fields[key]
            value = None
            if isinstance(kind, dict):
                value = _select(raw, start, kind)[0] if raw[start] == 123 else {}
            elif kind is int:
                if end - start <= 15 and re.fullmatch(
                    rb"0|[1-9][0-9]*", raw[start:end]
                ):
                    value = int(raw[start:end])
            elif raw[start] == 34 and end - start <= 162:
                value = json.loads(raw[start:end])
            selected[name] = value
        at = _skip(raw, end)
        if raw[at] == 125:
            break
        if raw[at] != 44:
            raise ValueError
        at = _skip(raw, at + 1)
        if raw[at] == 125:
            raise ValueError
    return selected, at + 1


def _fields(line, match, fields):
    obj, end = _select(line, match.end(), fields)
    if line[end:].strip() != b"}":
        raise ValueError
    return obj


def _uuid(value):
    try:
        u = UUID(value)
        if u.version in (4, 7) and str(u) == value:
            return value
    except (TypeError, AttributeError, ValueError):
        pass
    return None


def _label(value):
    return (
        value
        if value and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}", value)
        else None
    )


def _hash(data):
    return hashlib.sha256(data).hexdigest()


def _identity(raw, origin):
    match = HEADER.match(raw)
    if not match or match[2] != b"session_meta":
        raise ValueError
    p = _fields(raw, match, META)
    thread = _uuid(p.get("id"))
    parent = _uuid(p.get("parent_thread_id"))
    spawn = p.get("source", {}).get("subagent", {}).get("thread_spawn", {})
    nested = _uuid(spawn.get("parent_thread_id"))
    if not thread or (parent and nested and parent != nested):
        raise ValueError
    role = p.get("thread_source")
    return dict(
        thread=thread,
        parent=parent or nested,
        session=_uuid(p.get("session_id")),
        origin=origin,
        source=role if role in SRC else "other",
        provider=_label(p.get("model_provider")),
    )


def _parse(line, meta, floor, now):
    m = HEADER.match(line)
    if not m:
        raise ValueError
    k = m[2]
    if k not in (b"event_msg", b"compacted", b"token_usage_record"):
        return
    dt = datetime.fromisoformat(m[1].decode("ascii"))
    if not dt.tzinfo:
        raise ValueError
    at = round(dt.timestamp() * 1000)
    if at < floor:
        return
    if at > now + 5000:
        raise ValueError
    if k == b"compacted":
        meta["compact"] = at
        return at, "compacted", {}
    if k == b"event_msg":
        prefix = line[m.end() : m.end() + 768]
        hit = TAG.match(prefix)
        if not hit:
            return
        tag = hit[1].decode("ascii")
        if tag == "item_completed":
            if b"ContextCompaction" not in prefix:
                return
        elif tag not in FAIL and tag not in {"task_complete", "task_started"}:
            return
        p = _fields(line, m, EVENT)
        if "thread_id" in p and p["thread_id"] not in (None, meta["thread"]):
            return
        if tag == "item_completed":
            if p.get("item", {}).get("type") != "ContextCompaction":
                return
            if 0 <= at - meta.get("compact", -1001) <= 1000:
                return
            tag = "possible_compaction"
        return at, tag, {"turn": _uuid(p.get("turn_id"))}
    if len(line) > 65536:
        raise ValueError
    p = _fields(line, m, USAGE)
    u = p.get("usage", {})
    rid = p.get("response_id")
    if not rid or not re.fullmatch(r"resp_[A-Za-z0-9_-]{1,140}", rid):
        return at, "missing_id", {}
    rid = _hash(rid.encode("ascii"))
    if not _uuid(p.get("thread_id")):
        return at, "missing_id", {}
    if p["thread_id"] != meta["thread"]:
        return at, "copy", dict(rid=rid)
    x = dict(
        rid=rid,
        model=_label(p.get("model")),
        turn=_uuid(p.get("turn_id")),
        root_turn=_uuid(p.get("root_turn_id")),
        inp=u.get("input_tokens"),
        read=u.get("cached_input_tokens"),
        write=u.get("cache_write_input_tokens"),
        out=u.get("output_tokens"),
        reasoning=u.get("reasoning_output_tokens"),
        total=u.get("total_tokens"),
        cumulative=p.get("thread_token_usage", {}).get("total_tokens"),
    )
    return at, "usage", x


def _rules(points):
    low = points[-3:]
    a = len(low) == 3 and all(i >= 32000 and 5 * r < i for i, r in low)
    reads = [r for i, r in points]
    b = (
        len(points) == 5
        and points[-1][0] >= 96000
        and points[-1][0] - points[0][0] >= 32000
        and all(x[0] <= y[0] for x, y in zip(points, points[1:]))
        and max(reads) - min(reads) <= 2048
        and 2 * sum(reads) < sum(i for i, r in points)
    )
    if a or b:
        z = points if b else low
        return (
            ("AB" if a and b else "A" if a else "B"),
            sum(i for i, r in z),
            sum(r for i, r in z),
        )


class _Ledger:
    def __init__(self, conn, stats, live):
        self.db = conn
        self.stats = stats
        self.now = stats["now_ms"]
        self.live = live
        self.streams = {}

    def stream(self, thread):
        if thread not in self.streams:
            row = self.db.execute(
                "SELECT state FROM engine_streams WHERE thread=?", (thread,)
            ).fetchone()
            self.streams[thread] = json.loads(row[0]) if row else {}
        return self.streams[thread]

    def save(self):
        self.db.executemany(
            "INSERT OR REPLACE INTO engine_streams VALUES(?,?,?)",
            [
                (t, s.get("at", self.now), json.dumps(s))
                for t, s in self.streams.items()
            ],
        )

    def problem(self, at, t, kind, reset=True):
        self.stats["invalid"] += 1
        self.db.execute("INSERT INTO quality VALUES(?,?,?)", (at, t, kind))
        if t and reset:
            self.stream(t)["pause"] = "invalid"

    def add(self, at, kind, x, meta):
        t = meta["thread"]
        if kind == "copy":
            if not self.db.execute(
                "SELECT 1 FROM usage WHERE rid=?", (x["rid"],)
            ).fetchone():
                if self.db.execute(
                    "INSERT OR IGNORE INTO engine_orphans VALUES(?,?)", (x["rid"], at)
                ).rowcount:
                    self.problem(at, t, "unconfirmed_copy", False)
            return
        if kind in {"invalid", "missing_id", "truncated", "oversize"}:
            self.problem(at, t, kind)
            return
        s = self.stream(t)
        if kind != "usage":
            if not self.db.execute(
                "SELECT 1 FROM markers WHERE thread=? AND kind=? AND at_ms=?",
                (t, kind, at),
            ).fetchone():
                self.db.execute(
                    "INSERT INTO markers VALUES(?,?,?,?)", (at, t, x.get("turn"), kind)
                )
                if kind not in ("task_complete", "task_started") and at >= s.get(
                    "at", 0
                ):
                    s["pause"] = kind
                if kind in FAIL - {"context_compacted"}:
                    self.problem(at, t, kind, False)
            return
        i, r, o = x["inp"], x["read"], x["out"]
        x.update(
            thread=t,
            session=meta["session"],
            source=meta["source"],
            provider=meta["provider"],
            parent=meta["parent"],
            at_ms=at,
            observed_ms=self.now,
            delta_ok=None,
        )
        old = self.db.execute("SELECT * FROM usage WHERE rid=?", (x["rid"],)).fetchone()
        if old:
            if any(
                old[k] != x[k]
                for k in (
                    "thread",
                    "turn",
                    "model",
                    "inp",
                    "read",
                    "write",
                    "out",
                    "total",
                    "reasoning",
                )
            ):
                self.problem(at, t, "conflicting_id")
            else:
                self.stats["duplicates"] += 1
            return
        if (
            i is None
            or i <= 0
            or r is None
            or r > i
            or o is None
            or i + o != x["total"]
        ):
            self.problem(at, t, "invalid_usage")
            return
        self.db.execute("DELETE FROM engine_orphans WHERE rid=?", (x["rid"],))
        if x["write"] is None:
            self.problem(at, t, "unknown_write", False)
        classified = bool(x["model"] and x["turn"] and x["provider"])
        late = at < s.get("at", 0)
        if late or not classified:
            why = "late" if late else "unclassified"
            self.problem(at, t, why)
        elif not s.get("origin"):
            why = "first"
        elif at >= self.live and (not s.get("live") or s["at"] < self.live):
            why = "activation"
        elif s.get("pause"):
            why = s["pause"]
        elif s["origin"] != meta["origin"]:
            why = "shard"
        elif x["model"] != s["model"] or x["provider"] != s["provider"]:
            why = "model"
        elif x["turn"] != s["turn"]:
            why = "turn"
        elif at - s["at"] > 900000:
            why = "idle"
        elif 10 * i < 7 * s["inp"]:
            why = "drop"
        else:
            why = None
        if (
            not late
            and meta["origin"] == s.get("origin")
            and x["cumulative"] is not None
            and s.get("cumulative") is not None
        ):
            x["delta_ok"] = int(x["cumulative"] - s["cumulative"] == x["total"])
            if not x["delta_ok"]:
                self.problem(at, t, "cumulative_mismatch")
                why = "invalid"
        pos = 1 if why else s["pos"] + 1
        x.update(boundary=why, warm=int(pos <= 2))
        self.db.execute(
            """INSERT INTO usage(at_ms,thread,session,turn,model,inp,read,write,out,
            rid,provider,parent,source,root_turn,reasoning,total,observed_ms,boundary,warm,delta_ok)
            VALUES(:at_ms,:thread,:session,:turn,:model,:inp,:read,:write,:out,:rid,:provider,
            :parent,:source,:root_turn,:reasoning,:total,:observed_ms,:boundary,:warm,:delta_ok)""",
            x,
        )
        self.stats["inserted"] += 1
        if late:
            return
        if why:
            s.clear()
            s.update(points=[], start=at, high=0)
        s.update(
            origin=meta["origin"],
            at=at,
            inp=i,
            live=at >= self.live,
            model=x["model"],
            provider=x["provider"],
            turn=x["turn"],
            pos=pos,
            cumulative=x["cumulative"],
        )
        if not classified or x["delta_ok"] == 0:
            s["pause"] = "invalid"
            return
        key = t, x["model"], x["provider"]
        s["high"] = s["high"] + 1 if 5 * r >= 4 * i else 0
        if s["high"] >= 3:
            self.stats["closed"] += self.db.execute(
                """UPDATE episodes SET closed_ms=?
              WHERE thread=? AND model=? AND provider=? AND closed_ms IS NULL AND last_ms<=?""",
                (at, *key, at),
            ).rowcount
        if pos > 2:
            s["points"] = (s["points"] + [[i, r]])[-5:]
            if hit := _rules(s["points"]):
                self.signal(key, at, s["start"], *hit)
        # C intentionally includes warm-up and crosses turn boundaries. Never
        # reopen a recovered episode just because earlier lows remain in view.
        if s["high"] < 3:
            n, inp, read = self.db.execute(
                """SELECT count(*),sum(inp),sum(read) FROM usage
                WHERE thread=? AND model=? AND provider=? AND at_ms>? AND at_ms<=?
                AND turn IS NOT NULL AND delta_ok IS NOT 0""",
                (*key, at - 600000, at),
            ).fetchone()
            if n >= 5 and inp - read >= 500000 and 2 * read < inp:
                self.signal(key, at, s["start"], "C", inp, read)

    def signal(self, key, at, start, rule, inp, read):
        row = self.db.execute(
            """SELECT * FROM episodes WHERE thread=? AND model=? AND provider=?
            AND (rule='C')=? ORDER BY opened_ms DESC LIMIT 1""",
            (*key, int(rule == "C")),
        ).fetchone()
        notify = int(rule != "C" and start >= self.live and 0 <= self.now - at <= FRESH)
        if row and (row["closed_ms"] is None or at - row["opened_ms"] < 1800000):
            # A historical, unsent episode must not suppress the first fresh
            # fully-live window. Keep the same ID and start its live evidence now.
            if notify and not row["notify"]:
                self.db.execute(
                    """UPDATE episodes SET opened_ms=?,last_ms=?,closed_ms=NULL,
                    rule=?,notify=1,inp=?,read=?,hits=1 WHERE id=?""",
                    (at, at, rule, inp, read, row["id"]),
                )
                self.stats["opened"] += 1
                return
            if row["rule"] != rule:
                rule = "AB"
            if inp - read < row["inp"] - row["read"]:
                inp, read = row["inp"], row["read"]
            self.db.execute(
                """UPDATE episodes SET rule=?,closed_ms=NULL,inp=?,read=?,hits=hits+1,
                last_ms=? WHERE id=?""",
                (rule, inp, read, at, row["id"]),
            )
            return
        uid = _hash(json.dumps([key, at, rule]).encode())[:32]
        self.db.execute(
            """INSERT INTO episodes(id,thread,model,provider,rule,opened_ms,closed_ms,
            notify,inp,read,last_ms,hits) VALUES(?,?,?,?,?,?,NULL,?,?,?,?,1)""",
            (uid, *key, rule, at, notify, inp, read, at),
        )
        self.stats["opened"] += 1


def _discover(source, stats, step, hot):
    # Native rollouts are in sessions/YYYY/MM/DD. Also allow a flat fixture.
    # Enumerate names, never read bodies here. Do not follow source links.
    if source.is_symlink() or not source.is_dir():
        raise OSError
    dirs = [(source, 0)]
    names = []
    today = datetime.fromtimestamp(stats["now_ms"] / 1000).date()
    while dirs:
        folder, depth = dirs.pop()
        try:
            with os.scandir(folder) as items:
                for e in items:
                    if e.name.startswith("rollout-") and e.name.endswith(".jsonl"):
                        if e.is_file(follow_symlinks=False):
                            names.append(e.path)
                    elif depth < 3 and re.fullmatch(
                        r"\d{4}" if not depth else r"\d{2}", e.name
                    ):
                        if not e.is_dir(follow_symlinks=False):
                            continue
                        if depth == 2 and step > 1:
                            # Recent and known-active days are polled each tick.
                            # Previously inactive old dates rotate in six cohorts.
                            try:
                                day = datetime.strptime(
                                    str(Path(e.path).relative_to(source)), "%Y/%m/%d"
                                ).date()
                            except ValueError:
                                continue
                            if (
                                (today - day).days > 7
                                and _hash(os.fsencode(e.path)) not in hot
                                and (day.toordinal() + step) % 6
                            ):
                                continue
                        dirs.append((e.path, depth + 1))
        except OSError:
            stats["errors"] += 1
    names.sort(reverse=True)
    return names


def _guard(f, pos, stats):
    stats["bytes"] += 2 * min(pos, 512)
    return _hash(
        os.pread(f.fileno(), min(pos, 512), 0)
        + os.pread(f.fileno(), min(pos, 512), max(0, pos - 512))
    )


def _piece(path, key, old, step, limit, floor, ledger):
    stats = ledger.stats
    events = []
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as f:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError
        size = st.st_size
        stamp = f"{st.st_dev}:{st.st_ino}"
        pos = old["pos"]
        partial = 0
        if pos and (
            old["stamp"] != stamp or size < pos or old["guard"] != _guard(f, pos, stats)
        ):
            pos = 0
            stats["rotations"] += 1
        meta = json.loads(old["meta"]) if pos and old["meta"] else None
        dropping = old["dropping"] if meta else 0
        remaining = limit

        def take(n):
            nonlocal remaining
            raw = f.readline(n)
            if not raw and n:
                raise OSError
            stats["bytes"] += len(raw)
            remaining -= len(raw)
            return raw

        if not meta:
            header = take(min(size, MAX_LINE))
            if not header.endswith(b"\n") and len(header) < MAX_LINE:
                pos, partial = 0, 1
            else:
                try:
                    meta = _identity(header, _hash(f"{key}:{stamp}:{step}".encode()))
                except (ValueError, IndexError, OverflowError):
                    ledger.problem(ledger.now, None, "invalid_header")
                    pos = size
                else:
                    pos = len(header)
                    if size - pos > BOOT_TAIL:
                        # First encounter only. Skip an intersected record,
                        # never read or publish a historical prefix as live.
                        pos = size - BOOT_TAIL
                        stats["bytes"] += 1
                        dropping = int(os.pread(fd, 1, pos - 1) != b"\n")
                        ledger.problem(
                            ledger.now, meta["thread"], "tail_limited", False
                        )
        f.seek(pos)
        while meta and pos < size and remaining:
            n = min(MAX_LINE, size - pos, remaining)
            line = take(n)
            if not line.endswith(b"\n"):
                if dropping or len(line) == MAX_LINE:
                    if not dropping:
                        # Large tool output and compacted records may span ticks.
                        # Only a discriminator and timestamp can cross the gap.
                        m = HEADER.match(line)
                        if not m or m[2] == b"token_usage_record":
                            meta["deferred"] = [
                                meta.get("last", ledger.now),
                                "oversize",
                                {},
                            ]
                        elif m[2] == b"compacted":
                            try:
                                meta["deferred"] = _parse(line, meta, floor, ledger.now)
                            except (ValueError, IndexError, OverflowError):
                                meta["deferred"] = [
                                    meta.get("last", ledger.now),
                                    "invalid",
                                    {},
                                ]
                    dropping = 1
                    pos = f.tell()
                    partial = int(pos == size)
                else:
                    # Keep the start offset for reread on the next append.
                    partial = int(f.tell() == size)
                break
            pos = f.tell()
            if dropping:
                dropping = 0
                parsed = meta.pop("deferred", None)
            else:
                try:
                    parsed = _parse(line, meta, floor, ledger.now)
                except (ValueError, IndexError, OverflowError):
                    parsed = (meta.get("last", floor), "invalid", {})
            if parsed:
                meta["last"] = parsed[0]
                events.append((*parsed, meta))
        if os.fstat(fd).st_size < size:
            raise OSError
        guard = _guard(f, pos, stats)
    ledger.db.execute(
        """UPDATE engine_files SET stamp=?,pos=?,size=?,mtime=?,guard=?,meta=?,
        dropping=?,partial=?,checked=?,queued=?,touch_ms=? WHERE key=?""",
        (
            stamp,
            pos,
            size,
            st.st_mtime_ns,
            guard,
            json.dumps(meta) if meta else None,
            dropping,
            partial,
            step,
            step + 1 if not partial and pos < size else 0,
            ledger.now,
            key,
        ),
    )
    return events


def _scan(source, ledger, floor, step, rotation):
    db, stats = ledger.db, ledger.stats
    hot = {r[0] for r in db.execute("SELECT key FROM engine_hot")}
    paths = _discover(source, stats, step, hot)
    # Keep a hot lane for new dates, plus a persistent round-robin lane for
    # resumed old threads. Bound stat calls as well as opens and bytes.
    complete = len(paths) <= MAX_STATS
    if not complete:
        hot = MAX_STATS // 4
        cold = paths[hot:]
        start = rotation % len(cold)
        paths = paths[:hot] + (cold[start:] + cold[:start])[: MAX_STATS - hot]
        rotation = (start + MAX_STATS - hot) % len(cold)
    pending = []
    waiting = {
        r[0]
        for r in db.execute("SELECT key FROM engine_files WHERE queued>0 OR partial>0")
    }
    for path in paths:
        key = _hash(os.fsencode(path))
        waiting.discard(key)
        try:
            st = os.stat(path, follow_symlinks=False)
        except OSError:
            stats["errors"] += 1
            continue
        if not stat.S_ISREG(st.st_mode):
            continue
        old = db.execute("SELECT * FROM engine_files WHERE key=?", (key,)).fetchone()
        if not old:
            if st.st_mtime_ns // 1000000 < floor:
                continue
            old = dict(
                key=key,
                stamp=None,
                pos=0,
                size=st.st_size,
                mtime=-1,
                partial=0,
                dropping=0,
                checked=0,
                queued=0,
                touch_ms=ledger.now,
            )
        if (
            old["stamp"] == f"{st.st_dev}:{st.st_ino}"
            and old["mtime"] == st.st_mtime_ns
            and old["size"] == st.st_size
            and not old["queued"]
        ):
            continue
        pending.append(
            (old["queued"] or step, -st.st_mtime_ns, key, path, old, st.st_size)
        )
    # Name discovery and stat inventory do not hold a write lock. A single
    # tick writer owns the cursor; callers can use WAL for concurrent readers.
    if not db.in_transaction:
        db.execute("BEGIN IMMEDIATE")
    # Pending files are on hot days. If a rotation removed one before
    # completion, expose the gap instead of keeping a phantom backlog.
    if complete and not stats["errors"]:
        for key in waiting:
            ledger.problem(ledger.now, None, "pending_disappeared")
            db.execute("DELETE FROM engine_files WHERE key=?", (key,))
    for folder in {os.path.dirname(e[3]) for e in pending}:
        db.execute(
            "INSERT OR REPLACE INTO engine_hot VALUES(?,?)",
            (_hash(os.fsencode(folder)), ledger.now),
        )
    for queue, _, key, path, old, size in pending:
        if not old["queued"]:
            db.execute(
                """INSERT INTO engine_files(key,pos,size,mtime,partial,dropping,checked,queued,touch_ms)
                VALUES(?,0,?,-1,0,0,0,?,?) ON CONFLICT(key) DO UPDATE SET
                queued=excluded.queued,size=excluded.size,touch_ms=excluded.touch_ms""",
                (key, size, queue, ledger.now),
            )
    events = []
    for _, _, key, path, old, _ in sorted(pending)[:MAX_FILES]:
        limit = min(MAX_FILE, MAX_TICK - stats["bytes"] - 2049)
        if limit < MAX_LINE:
            break
        try:
            stats["files"] += 1
            events.extend(_piece(path, key, old, step, limit, floor, ledger))
        except OSError:
            stats["errors"] += 1
            db.execute("UPDATE engine_files SET queued=? WHERE key=?", (step + 1, key))
    for event in sorted(events, key=lambda e: e[0]):
        ledger.add(*event)
    ledger.save()
    return rotation


def tick(
    conn: sqlite3.Connection, source: Path, live_after_ms: int, now_ms: int
) -> dict:
    """Commit events, response IDs, episode state and file checkpoints together.

    live_after_ms is a stable cutover timestamp, never a rolling window. No
    activity is inferred from successful polls alone. A stale or absent stream
    cannot close an episode. SQL/storage failures roll back and propagate.
    """
    init(conn)
    stats = dict(
        now_ms=now_ms,
        files=0,
        bytes=0,
        inserted=0,
        duplicates=0,
        invalid=0,
        errors=0,
        opened=0,
        closed=0,
        rotations=0,
    )
    try:
        start, step, rotation = conn.execute(
            "SELECT start_ms,step,rotation FROM engine_scanner WHERE id=1"
        ).fetchone() or (now_ms, 0, 0)
        floor = max(start - 36 * HOUR, now_ms - 14 * 24 * HOUR)
        ledger = _Ledger(conn, stats, live_after_ms)
        try:
            rotation = _scan(Path(source), ledger, floor, step + 1, rotation)
        except OSError:
            stats["errors"] += 1
        conn.execute(
            "INSERT OR REPLACE INTO engine_scanner VALUES(1,?,?,?)",
            (start, step + 1, rotation),
        )
        conn.execute(
            "DELETE FROM engine_hot WHERE touch_ms<?", (now_ms - 7 * 24 * HOUR,)
        )
        partial, backlog = conn.execute("""SELECT coalesce(sum(partial),0),
             coalesce(sum(CASE WHEN queued>0 THEN max(0,size-pos) ELSE 0 END),0)
             FROM engine_files""").fetchone()
        last = conn.execute("SELECT max(at_ms) FROM usage").fetchone()[0]
        prior = conn.execute(
            "SELECT last_success_ms FROM engine_health WHERE id=1"
        ).fetchone()
        success = (prior[0] if prior else None) if stats["errors"] else now_ms
        stale = last is None or now_ms - last > FRESH or bool(stats["errors"])
        status = (
            "error"
            if stats["errors"]
            else "backlog"
            if backlog
            else "idle"
            if last is None
            else "stale"
            if stale
            else "ok"
        )
        stats.update(
            last_event_ms=last,
            last_success_ms=success,
            ok=not stats["errors"],
            stale=stale,
            status=status,
            backlog_bytes=backlog,
            partial=partial,
        )
        conn.execute(
            """INSERT OR REPLACE INTO engine_health
          VALUES(1,:now_ms,:last_success_ms,:last_event_ms,:status,:backlog_bytes,:errors,:invalid)""",
            stats,
        )
        conn.execute(
            "DELETE FROM engine_streams WHERE at_ms<?", (now_ms - 14 * 24 * HOUR,)
        )
        conn.execute(
            "DELETE FROM engine_files WHERE touch_ms<?", (now_ms - 14 * 24 * HOUR,)
        )
        conn.execute(
            "DELETE FROM engine_orphans WHERE at_ms<?", (now_ms - 14 * 24 * HOUR,)
        )
        conn.commit()
        return stats
    except BaseException:
        conn.rollback()
        raise
