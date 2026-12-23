"""Persistent notifications for verified current anomalies only. No test-send route."""

import hashlib
import time
from datetime import datetime, timezone

from slack_dm import Reject


def now():
    return time.time_ns() // 1000000


def alias(thread):
    return hashlib.sha256(thread.encode()).hexdigest()[:12]


def init(db):
    db.execute("""CREATE TABLE IF NOT EXISTS receipt(
 episode TEXT,kind TEXT,state TEXT,stamp INTEGER,attempts INTEGER,after_ms INTEGER,ack TEXT,
 PRIMARY KEY(episode,kind))""")
    db.execute("CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY,v INTEGER)")
    db.execute("CREATE TABLE IF NOT EXISTS bookmark(ms INTEGER PRIMARY KEY)")
    db.execute(
        "CREATE TABLE IF NOT EXISTS history(metric TEXT PRIMARY KEY, val INTEGER)"
    )


def setting(db, key, default=0):
    q = db.execute("SELECT v FROM settings WHERE k=?", (key,)).fetchone()
    return q[0] if q else default


def setv(db, k, v):
    db.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (k, v))


def recover_uncertain(db):
    # Only called after obtaining the exclusive process lock.
    with db:
        db.execute("UPDATE receipt SET state='unknown' WHERE state='claimed'")


def ready(db, t):
    active = setting(db, "slack_since")
    stat = db.execute(
        "SELECT status,last_success_ms FROM engine_health WHERE id=1"
    ).fetchone()
    if (
        not active
        or not stat
        or stat[0] not in ("ok", "idle")
        or not stat[1]
        or not 0 <= t - stat[1] < 45000
    ):
        return []
    if setting(db, "pause_until") > t:
        return []
    result = []
    for e in db.execute(
        """SELECT e.*,a.state AS initial,b.state AS recovery,coalesce(a.after_ms,0) AS defer1,
 coalesce(b.after_ms,0) AS defer2 FROM episodes e
 LEFT JOIN receipt a ON e.id=a.episode AND a.kind='open'
 LEFT JOIN receipt b ON e.id=b.episode AND b.kind='close'
 WHERE e.notify=1 AND e.rule IN ('A','B','AB') AND e.opened_ms>=? AND
 (e.closed_ms IS NULL OR e.closed_ms>=?) ORDER BY e.opened_ms""",
        (active, t - 900000),
    ):
        if e["closed_ms"] is None:
            if e["initial"] not in (None, "retry") or e["defer1"] > t:
                continue
            if not 0 <= t - e["last_ms"] <= 120000 or t - e["opened_ms"] > 1800000:
                continue
            # New episodes require a 30 minute gap from the previous accepted alert for this thread.
            if db.execute(
                """SELECT 1 FROM receipt r JOIN episodes old ON old.id=r.episode
      WHERE r.kind='open' AND r.state IN ('sent','claimed','unknown') AND old.thread=?
      AND old.id<>? AND r.stamp>? LIMIT 1""",
                (e["thread"], e["id"], e["opened_ms"] - 1800000),
            ).fetchone():
                continue
            result.append((e, "open"))
        elif (
            e["initial"] == "sent"
            and e["recovery"] in (None, "retry")
            and e["defer2"] <= t
            and e["closed_ms"] <= t
        ):
            if db.execute(
                """SELECT 1 FROM episodes WHERE thread=? AND opened_ms>? AND closed_ms IS NULL AND rule!='C'""",
                (e["thread"], e["opened_ms"]),
            ).fetchone():
                continue
            result.append((e, "close"))
    return result


def render(e, kind):
    key = alias(e["thread"])
    phase = "恢复" if kind == "close" else "持续低复用"
    at = e["closed_ms"] if kind == "close" else e["opened_ms"]
    dt = datetime.fromtimestamp(at / 1000, timezone.utc).strftime("%m/%d %H:%M")
    text = f"Codex 缓存{phase}  {dt} UTC\n会话 {key} · 规则 {e['rule']}"
    if kind == "open":
        text += f"\n异常窗口命中 {100 * e['read'] / max(e['inp'], 1):.1f}% · 未读 {e['inp'] - e['read']:,} token。请核对近期上下文变化。"
    else:
        text += "\n连续三笔有效请求命中率已回到 80% 或以上。"
    return text + "\n在本机页面选择对应会话短码查看逐笔数据。"


def finish(db, episode, kind, stage, t, ack=None, wait=0):
    with db:
        db.execute(
            "UPDATE receipt SET state=?, stamp=?, after_ms=?, ack=? WHERE episode=? AND kind=? AND state='claimed'",
            (stage, t, t + wait, ack, episode, kind),
        )
        if stage == "retry":
            setv(db, "pause_until", t + wait)


def deliver_one(db, factory, clock=now):
    work = ready(db, clock())
    if not work:
        return "quiet"
    e, kind = work[0]
    eid = e["id"]
    try:
        client = factory()
    except Exception as ex:
        # Token lookup/auth-test did not post anything.
        with db:
            n = setting(db, "auth_errors") + 1
            setv(db, "auth_errors", n)
            setv(
                db,
                "pause_until",
                clock()
                + max(min(600, 15 * 2 ** min(n, 5)), getattr(ex, "wait", 30)) * 1000,
            )
        return "blocked"
    db.execute("BEGIN IMMEDIATE")
    try:
        # Revalidate after any I/O; another tick may already have recovered.
        current = next(
            (z for z, k in ready(db, clock()) if z["id"] == eid and k == kind), None
        )
        if not current:
            db.rollback()
            return "quiet"
        db.execute(
            """INSERT INTO receipt VALUES (?,?,'claimed',?,1,0,NULL)
   ON CONFLICT(episode,kind) DO UPDATE SET state='claimed',stamp=excluded.stamp,attempts=receipt.attempts+1
   WHERE receipt.state='retry'""",
            (eid, kind, clock()),
        )
        if db.execute("SELECT changes()").fetchone()[0] != 1:
            db.rollback()
            return "quiet"
        count = db.execute(
            "SELECT attempts FROM receipt WHERE episode=? AND kind=?", (eid, kind)
        ).fetchone()[0]
        setv(db, "auth_errors", 0)
        db.commit()
    except Exception:
        db.rollback()
        raise
    try:
        ack = client.post(render(current, kind))
    except Reject as ex:
        wait = max(ex.wait, min(900, 30 * 2 ** min(count, 5))) * 1000
        finish(db, eid, kind, "retry", clock(), wait=wait)
        return "retry"
    except Exception:
        finish(db, eid, kind, "unknown", clock())
        return "unknown"
    finish(db, eid, kind, "sent", clock(), ack)
    return "sent"
