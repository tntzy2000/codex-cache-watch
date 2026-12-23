"""Local SQLite summaries, a same-origin dashboard and optional metrics export."""

import json
import os
import re
import sqlite3
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from socketserver import TCPServer
from urllib.parse import parse_qs, urlsplit

import dispatch
import engine
from dispatch import alias, now, setting, setv

HERE = Path(__file__).resolve().parent
DAY = 86400000
STATS = "count(*) AS n, coalesce(sum(inp),0) AS i, coalesce(sum(read),0) AS r, coalesce(sum(out),0) AS o, sum(write) AS w, count(write) AS known"


def connect(home):
    db = sqlite3.connect(home / "state.sqlite", timeout=10)
    db.row_factory = sqlite3.Row
    db.create_function("tag", 1, alias, deterministic=True)
    return db


def init(db):
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    with db:
        engine.init(db)
        dispatch.init(db)
        db.execute("CREATE INDEX IF NOT EXISTS usage_session ON usage(session,at_ms)")
        db.execute("CREATE INDEX IF NOT EXISTS usage_by_thread ON usage(thread,at_ms)")
        db.execute("CREATE INDEX IF NOT EXISTS receipt_stamp ON receipt(stamp)")
        db.execute(
            "CREATE TABLE IF NOT EXISTS scan_stats(bucket INTEGER PRIMARY KEY, ticks INTEGER, errors INTEGER, backlog INTEGER, peak_bytes INTEGER, peak_delay INTEGER)"
        )


def one(db, q, args=()):
    return dict(db.execute(q, args).fetchone())


def rows(db, q, args=()):
    return [dict(x) for x in db.execute(q, args)]


def status(db, t):
    r = db.execute("SELECT * FROM engine_health WHERE id=1").fetchone()
    s = dict(r) if r else {}
    if (
        s.get("status") == "stale"
        and not s.get("errors")
        and not s.get("backlog_bytes")
    ):
        s["status"] = "idle"
    if not s.get("last_success_ms") or t - s["last_success_ms"] > 45000:
        s["status"] = "stale"
    return s


def calculate(db, t):
    health = status(db, t)
    latest = health.get("last_event_ms") or 0
    a = one(db, "SELECT " + STATS + " FROM usage")
    b = one(
        db,
        "SELECT " + STATS + " FROM usage WHERE at_ms>? AND at_ms<=?",
        (t - 3600000, t),
    )
    active = one(
        db,
        """SELECT count(*) FILTER (WHERE rule!='C') AS incidents,
  count(*) FILTER (WHERE closed_ms IS NOT NULL AND rule!='C') AS recoveries,
  count(*) FILTER (WHERE closed_ms IS NULL AND rule!='C') AS alerts,
  count(*) FILTER (WHERE closed_ms IS NULL AND rule='C') AS review FROM episodes""",
    )
    hist = {r["metric"]: r["val"] for r in db.execute("SELECT * FROM history")}

    def prev(k):
        return hist.get(k, 0)

    lag = setting(db, "backlog_start")
    return dict(
        heartbeat_seconds=t // 1000,
        last_response_seconds=latest // 1000,
        input_tokens_total=a["i"] + prev("i"),
        read_tokens_total=a["r"] + prev("r"),
        nonread_tokens_total=a["i"] - a["r"] + prev("i") - prev("r"),
        output_tokens_total=a["o"] + prev("o"),
        responses_total=a["n"] + prev("n"),
        invalid_total=db.execute("SELECT count(*) FROM quality").fetchone()[0]
        + prev("invalid"),
        active_incidents=active["alerts"],
        pending_review=active["review"],
        lag_seconds=max(0, (t - lag) // 1000) if lag else 0,
        healthy=int(
            health.get("status") in ("ok", "idle")
            and not health.get("errors")
            and not health.get("backlog_bytes")
        ),
        input_tokens_1h=b["i"],
        read_tokens_1h=b["r"],
        nonread_tokens_1h=b["i"] - b["r"],
        responses_1h=b["n"],
        incidents_total=active["incidents"] + prev("incidents"),
        recoveries_total=active["recoveries"] + prev("recoveries"),
    )


def write_prom(path, data):
    if (
        path.is_symlink()
        or path.parent.is_symlink()
        or path.parent.stat().st_uid != os.getuid()
        or path.parent.stat().st_mode & 0o077
    ):
        raise PermissionError
    with tempfile.NamedTemporaryFile(
        "w", dir=path.parent, prefix=".cache-", delete=False
    ) as fp:
        for k, v in sorted(data.items()):
            fp.write("codex_cache_" + k + " " + str(int(v)) + "\n")
        fp.flush()
        os.fsync(fp.fileno())
    os.replace(fp.name, path)


def purge(db, t):
    if t - setting(db, "cleanup") < 3600000:
        return
    cutoff = t - 14 * DAY
    with db:
        old = one(db, "SELECT " + STATS + " FROM usage WHERE at_ms<?", (cutoff,))
        old["invalid"] = db.execute(
            "SELECT count(*) FROM quality WHERE at_ms<?", (cutoff,)
        ).fetchone()[0]
        old["incidents"] = old["recoveries"] = db.execute(
            "SELECT count(*) FROM episodes WHERE closed_ms<? AND rule!='C'", (cutoff,)
        ).fetchone()[0]
        for k in ("i", "r", "o", "n", "invalid", "incidents", "recoveries"):
            db.execute(
                "INSERT INTO history VALUES (?,?) ON CONFLICT(metric) DO UPDATE SET val=history.val+excluded.val",
                (k, old[k]),
            )
        for table in ("usage", "quality", "markers"):
            db.execute("DELETE FROM " + table + " WHERE at_ms<?", (cutoff,))
        db.execute("DELETE FROM episodes WHERE closed_ms<?", (cutoff,))
        db.execute(
            "DELETE FROM receipt WHERE stamp<? AND episode NOT IN (SELECT id FROM episodes)",
            (cutoff,),
        )
        db.execute("DELETE FROM bookmark WHERE ms<?", (cutoff,))
        db.execute("DELETE FROM scan_stats WHERE bucket<?", (cutoff - 60000,))
        db.execute("DELETE FROM engine_streams WHERE at_ms<?", (cutoff,))
        db.execute("DELETE FROM engine_orphans WHERE at_ms<?", (cutoff,))
        setv(db, "cleanup", t)


def review(db, t, days=7):
    start = setting(db, "activated")
    lo = max(start, t - days * DAY)
    end = t
    return dict(
        activated_ms=start,
        through_ms=end,
        as_of_ms=t,
        scan=one(
            db,
            "SELECT min(bucket) AS first_bucket, sum(ticks) AS ticks,sum(errors) AS errors,sum(backlog) AS scans_backlogged,max(peak_bytes) AS peak_bytes,max(peak_delay) AS peak_delay_ms FROM scan_stats WHERE bucket BETWEEN ? AND ?",
            (lo - lo % 60000, end),
        ),
        delay=one(
            db,
            "SELECT count(*) AS n,max(observed_ms-at_ms) AS max_ms,sum(observed_ms-at_ms>120000) AS late_2m FROM usage WHERE at_ms BETWEEN ? AND ?",
            (lo, end),
        ),
        totals=one(
            db, "SELECT " + STATS + " FROM usage WHERE at_ms BETWEEN ? AND ?", (lo, end)
        ),
        rules=rows(
            db,
            """SELECT rule,notify,count(*) AS n,sum(closed_ms IS NOT NULL) AS closed,
   sum(closed_ms IS NOT NULL AND closed_ms-opened_ms<=120000) AS fast_recovery,
   sum(inp-read) AS flagged_window_nonread FROM episodes WHERE opened_ms BETWEEN ? AND ? GROUP BY rule,notify""",
            (lo, end),
        ),
        candidates=rows(
            db,
            """SELECT tag(thread) AS ref,model,rule,opened_ms,closed_ms,notify,inp,read,hits FROM episodes
    WHERE opened_ms BETWEEN ? AND ? ORDER BY opened_ms""",
            (lo, end),
        ),
        delivery=rows(
            db,
            "SELECT kind,state,count(*) AS n,sum(attempts) AS attempts FROM receipt JOIN episodes ON id=episode WHERE opened_ms BETWEEN ? AND ? GROUP BY kind,state",
            (lo, end),
        ),
        quality=rows(
            db,
            "SELECT kind,count(*) AS n FROM quality WHERE at_ms BETWEEN ? AND ? GROUP BY kind",
            (lo, end),
        ),
    )


def view(db, args, t):
    hours = max(1, min(336, int(args.get("hours", "24"))))
    lo = max(t - 14 * DAY, int(args.get("start", t - hours * 3600000)))
    hi = min(t, int(args.get("end", t)))
    if hi < lo:
        raise ValueError
    which = args.get("thread", "")
    page = max(0, min(99999, int(args.get("page", "0"))))
    if which and not re.fullmatch("[0-9a-f]{12}", which):
        raise ValueError
    where = "at_ms>? AND at_ms<=?"
    params = [lo, hi]
    if which:
        v = db.execute(
            "SELECT thread,session FROM usage WHERE tag(thread)=? ORDER BY at_ms DESC LIMIT 1",
            (which,),
        ).fetchone()
        if not v:
            raise ValueError
        if args.get("family") == "1" and v["session"]:
            where += " AND session=?"
            params.append(v["session"])
        else:
            where += " AND thread=?"
            params.append(v["thread"])
    summary = one(
        db,
        "SELECT "
        + STATS
        + ", min(at_ms) AS first,max(at_ms) AS last FROM usage WHERE "
        + where,
        params,
    )
    threads = rows(
        db,
        "SELECT tag(thread) AS ref,source,max(at_ms) AS last,"
        + STATS
        + " FROM usage WHERE at_ms>? AND at_ms<=? GROUP BY thread ORDER BY last DESC LIMIT 500",
        (lo, hi),
    )
    pts = rows(
        db,
        "SELECT at_ms AS t,inp AS i,read AS r,write AS w,out AS o,tag(thread) AS ref,model,boundary,warm FROM usage WHERE "
        + where
        + " ORDER BY at_ms DESC,rowid DESC LIMIT 180 OFFSET ?",
        [*params, page * 180],
    )
    turns = rows(
        db,
        """WITH g AS (SELECT thread,turn,min(at_ms) AS first,max(at_ms) AS last,tag(thread) AS ref,"""
        + STATS
        + """
    FROM usage WHERE """
        + where
        + """ GROUP BY thread,turn ORDER BY last DESC LIMIT 80)
    SELECT ref,first,last,n,i,r,o,known,w,(SELECT kind FROM markers m WHERE m.thread=g.thread AND m.turn=g.turn AND
    m.kind IN ('task_complete','turn_aborted','task_aborted','task_failed','turn_failed') AND m.at_ms<=? ORDER BY at_ms DESC LIMIT 1) AS ended FROM g ORDER BY last DESC""",
        [*params, hi],
    )
    episodes = rows(
        db,
        """SELECT tag(thread) AS ref,model,rule,opened_ms,closed_ms,inp,read,hits,notify,
  (SELECT state FROM receipt WHERE episode=e.id AND kind='open') AS sent,
  (SELECT state FROM receipt WHERE episode=e.id AND kind='close') AS recovered FROM episodes e
  ORDER BY closed_ms IS NULL DESC,opened_ms DESC LIMIT 80""",
    )
    return dict(
        quality_total=db.execute("SELECT count(*) FROM quality").fetchone()[0],
        responses=db.execute("SELECT count(*) FROM usage").fetchone()[0],
        t=t,
        start=lo,
        end=hi,
        s=summary,
        page=page,
        points=pts[::-1],
        turns=turns,
        threads=threads,
        episodes=episodes,
        h=status(db, t),
        activated=setting(db, "activated"),
        slack_blocked=setting(db, "pause_until") > t,
        delivery_unknown=db.execute(
            "SELECT count(*) FROM receipt WHERE state='unknown'"
        ).fetchone()[0],
        last_publish=setting(db, "last_publish"),
        marks=[
            r[0]
            for r in db.execute("SELECT ms FROM bookmark ORDER BY ms DESC LIMIT 100")
        ],
    )


def handler(home, port, *, demo=False, slack=False, metrics=False):
    host = "127.0.0.1:" + str(port)

    class UI(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def reply(self, obj, code=200, fmt="application/json; charset=utf-8"):
            payload = (
                obj
                if isinstance(obj, bytes)
                else json.dumps(obj, separators=(",", ":")).encode()
            )
            self.send_response(code)
            self.send_header("Content-Type", fmt)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'none'; frame-ancestors 'none'; style-src 'self' 'unsafe-inline'; script-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'",
            )
            self.end_headers()
            self.wfile.write(payload)

        def handle_request(self, post=False):
            if self.headers.get("Host") != host:
                return self.reply({}, 403)
            if self.headers.get("Sec-Fetch-Site", "none") not in (
                "same-origin",
                "none",
            ):
                if (
                    post
                    or self.path != "/"
                    or self.headers.get("Sec-Fetch-Mode") != "navigate"
                    or self.headers.get("Sec-Fetch-Dest") != "document"
                ):
                    return self.reply({}, 403)
            url = urlsplit(self.path)
            if post and (
                self.headers.get("Origin") != "http://" + host
                or self.headers.get("X-Cache-Watch") != "local"
            ):
                return self.reply({}, 403)
            if not post and url.path in ("/", "/ui.js"):
                f = "index.html" if url.path == "/" else "ui.js"
                return self.reply(
                    (HERE / f).read_bytes(),
                    200,
                    "text/html; charset=utf-8"
                    if f.endswith("html")
                    else "application/javascript; charset=utf-8",
                )
            db = connect(home)
            try:
                args = {
                    k: v[0] for k, v in parse_qs(url.query, max_num_fields=10).items()
                }
                if post and url.path == "/api/mark":
                    ts = now()
                    with db:
                        db.execute("INSERT OR IGNORE INTO bookmark VALUES (?)", (ts,))
                    return self.reply(dict(ms=ts))
                if post and not demo and url.path == "/api/open":
                    ref = args.get("thread", "")
                    if not re.fullmatch("[0-9a-f]{12}", ref):
                        raise ValueError
                    x = db.execute(
                        "SELECT DISTINCT thread FROM usage WHERE tag(thread)=?", (ref,)
                    ).fetchall()
                    if len(x) != 1 or not re.fullmatch("[0-9a-f-]{36}", x[0][0]):
                        raise ValueError
                    return self.reply(dict(url="codex://threads/" + x[0][0]))
                if not post and url.path == "/api/view":
                    db.execute("BEGIN")
                    return self.reply(
                        dict(
                            view(db, args, now()),
                            demo=demo,
                            slack=slack,
                            metrics=metrics,
                        )
                    )
                return self.reply({}, 404)
            except (ValueError, OverflowError):
                return self.reply({}, 400)
            except sqlite3.Error:
                return self.reply({}, 503)
            finally:
                db.close()

        def do_GET(self):
            self.handle_request()

        def do_POST(self):
            self.handle_request(True)

    return UI


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def server_bind(self):
        # Avoid reverse-DNS lookups for a loopback-only listener.
        TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]

    def handle_error(self, *a):
        pass


def tick(db, source, path, *, slack=False):
    t = now()
    active = setting(db, "activated")
    # A new opt-in to notifications starts with a clean decision boundary.
    gate = setting(db, "slack_since") if slack else 0
    result = engine.tick(db, source, gate or 2**60, t)
    with db:
        setv(
            db,
            "backlog_start",
            (setting(db, "backlog_start") or t) if result.get("backlog_bytes") else 0,
        )
        delay = t - (setting(db, "backlog_start") or t)
        db.execute(
            """INSERT INTO scan_stats VALUES(?,1,?,?,?,?) ON CONFLICT(bucket) DO UPDATE SET ticks=ticks+1,
     errors=errors+excluded.errors,backlog=backlog+excluded.backlog,peak_bytes=max(peak_bytes,excluded.peak_bytes),
     peak_delay=max(peak_delay,excluded.peak_delay)""",
            (
                t - t % 60000,
                result["errors"],
                int(bool(result["backlog_bytes"])),
                result["backlog_bytes"],
                max(0, delay),
            ),
        )
        if (
            result.get("status") in ("ok", "idle", "stale")
            and result.get("ok")
            and not result["backlog_bytes"]
            and not result.get("errors")
        ):
            if not active:
                setv(db, "activated", now())
            if slack and not gate:
                setv(db, "slack_since", now())
    purge(db, t)
    if path:
        write_prom(path, calculate(db, now()))
        with db:
            setv(db, "last_publish", now())
    return result


def poll_seconds(result, advanced):
    return (
        1
        if advanced and result.get("ok") and result.get("backlog_bytes", 0) > 0
        else 10
    )
