"""Local cache diagnostics. Demo mode neither reads user logs nor sends notifications."""

import argparse
import hashlib
import json
import os
import signal
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from contextlib import ExitStack, closing
from pathlib import Path

try:
    import fcntl
except ImportError:
    fcntl = None
import demo
import dispatch
import probe
import service
from dispatch import now, setting, setv
from slack_dm import Destination

VERSION = "0.1.0"
if (
    sys.version_info < (3, 11)
    or fcntl is None
    or os.name != "posix"
    or not hasattr(os, "pread")
    or not hasattr(os, "O_NOFOLLOW")
):
    raise SystemExit(
        "Requires Python 3.11+ on a POSIX system with O_NOFOLLOW and pread."
    )


ROOT = Path(__file__).resolve().parent
LOOPBACK = "127.0.0.1"


def source_dir(value):
    source = Path(value).expanduser()
    if source.is_symlink() or not source.is_dir():
        raise ValueError("The source must be an existing directory, not a symlink.")
    return source.resolve()


def output_path(value):
    path = Path(value).expanduser()
    if path.is_symlink():
        raise ValueError("Refusing symlinked output.")
    path = path.resolve()
    if path.is_relative_to(ROOT):
        raise ValueError("Choose an output directory outside the source code.")
    return path


def ensure_private(path, *, create=True):
    if create:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if (
        not path.is_dir()
        or path.is_symlink()
        or path.stat().st_uid != os.getuid()
        or path.stat().st_mode & 0o077
    ):
        raise ValueError("Use a dedicated directory owned by you with mode 0700.")
    for item in path.iterdir():
        if (
            item.is_symlink()
            or not item.is_file()
            or item.stat().st_uid != os.getuid()
            or item.stat().st_nlink != 1
        ):
            raise ValueError("Refusing links or non-private files in output.")


def exclusive(stack, path, identity):
    # The marker binds output to one source and prevents accidental takeover.
    marker = path / ".cache-watch"
    if not marker.exists() and any(path.iterdir()):
        raise ValueError("Choose an empty directory for a new output.")
    lock = stack.enter_context(
        os.fdopen(os.open(marker, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), "r+b")
    )
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise ValueError("This output is already in use.") from None
    expected = hashlib.sha256(os.fsencode(identity)).hexdigest().encode()
    actual = lock.read(100)
    if actual and actual != expected:
        raise ValueError(
            "This directory belongs to another source. Use a new directory."
        )
    if not actual:
        lock.write(expected)
        lock.flush()
        os.fsync(lock.fileno())


def configure(db, destination):
    service.init(db)
    dispatch.recover_uncertain(db)
    with db:
        if destination:
            fingerprint = "dm-" + destination.fingerprint()
            if setting(db, "dm_binding", fingerprint) != fingerprint:
                raise ValueError(
                    "Slack destination changed. Choose a separate state directory."
                )
            setv(db, "dm_binding", fingerprint)
        else:
            setv(db, "slack_since", 0)
            db.execute(
                "UPDATE episodes SET notify=0 WHERE id NOT IN (SELECT episode FROM receipt)"
            )


def sender(state, stop, destination):
    with closing(service.connect(state)) as db:
        while not stop.wait(4):
            try:
                dispatch.deliver_one(db, destination.validated)
            except Exception:
                db.rollback()
                stop.wait(15)


def serve(source, state, port, metrics=None, destination=None, synthetic=False):
    outputs = [source, state] + ([metrics] if metrics else [])
    if any(
        a.is_relative_to(b)
        for i, a in enumerate(outputs)
        for j, b in enumerate(outputs)
        if i != j
    ):
        raise ValueError(
            "Keep input, state and metrics in separate, non-nested directories."
        )
    with ExitStack() as stack:
        for folder in outputs[1:]:
            ensure_private(folder)
            exclusive(stack, folder, source if folder == state else state)
        path = metrics / "codex_cache.prom" if metrics else None
        server = stack.enter_context(
            service.Server((LOOPBACK, port), service.handler(state, 0))
        )
        server.RequestHandlerClass = service.handler(
            state,
            server.server_port,
            demo=synthetic,
            slack=bool(destination),
            metrics=bool(path),
        )
        stop = threading.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, lambda *_: stop.set())
        db = stack.enter_context(closing(service.connect(state)))
        configure(db, destination)
        first = service.tick(db, source, path, slack=bool(destination))
        if synthetic:
            with db:
                for delta in (30000, 50000):
                    db.execute(
                        "INSERT INTO bookmark VALUES(?)", (first["now_ms"] - delta,)
                    )
        workers = [
            threading.Thread(target=server.serve_forever, args=(0.2,), daemon=True)
        ]
        if destination:
            workers.append(
                threading.Thread(
                    target=sender, args=(state, stop, destination), daemon=True
                )
            )
        for worker in workers:
            worker.start()
        print(f"http://{LOOPBACK}:{server.server_port}/", flush=True)
        try:
            interval = service.poll_seconds(first, first.get("bytes", 0) > 0)
            while not stop.wait(interval):
                started = time.monotonic()
                interval = 10
                try:
                    checkpoint = "SELECT coalesce(sum(pos),0) FROM engine_files"
                    before = db.execute(checkpoint).fetchone()[0]
                    result = service.tick(db, source, path, slack=bool(destination))
                    after = db.execute(checkpoint).fetchone()[0]
                    interval = service.poll_seconds(result, after > before)
                except (OSError, sqlite3.Error, PermissionError):
                    db.rollback()
                    with db:
                        db.execute(
                            "UPDATE engine_health SET status='error',errors=errors+1 WHERE id=1"
                        )
                        setv(db, "last_error", now())
                    print(
                        "Local I/O failed. Check state, source and metrics permissions.",
                        file=sys.stderr,
                    )
                interval = max(0.5, interval - time.monotonic() + started)
        finally:
            stop.set()
            server.shutdown()
            for worker in workers:
                worker.join()


def inspect(args):
    state = output_path(args.state)
    ensure_private(state, create=False)
    if not (state / ".cache-watch").is_file() or not (state / "state.sqlite").is_file():
        raise ValueError("No local state found. Run the collector first.")
    with closing(service.connect(state)) as db:
        t = now()
        if args.command == "mark":
            with db:
                db.execute("INSERT OR IGNORE INTO bookmark VALUES (?)", (t,))
            return {"bookmark_ms": t}
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if args.command == "review":
            return service.review(db, t)
        return dict(
            health=service.status(db, t),
            metrics=service.calculate(db, t),
            activated=setting(db, "activated"),
            last_metrics_write=setting(db, "last_publish"),
            last_slack_activation=setting(db, "slack_since"),
        )


def test():
    suite = unittest.TestSuite()
    for name in ("tests", "monitoring"):
        suite.addTests(
            unittest.TestLoader().discover(str(ROOT / name), pattern="test_*.py")
        )
    if not suite.countTestCases():
        raise ValueError("No tests found.")
    return 0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--version", action="version", version="%(prog)s " + VERSION)
    commands = p.add_subparsers(dest="command")
    for cmd in ("demo", "run", "probe", "review", "status", "mark", "test"):
        sub = commands.add_parser(cmd)
        if cmd in ("demo", "run"):
            sub.add_argument(
                "--port",
                default=0,
                type=int,
                help="local port, 0 chooses an available port",
            )
        if cmd in ("probe", "run"):
            sub.add_argument(
                "--source", required=True, help="directory containing rollout logs"
            )
        if cmd in ("run", "mark", "review", "status"):
            sub.add_argument(
                "--state", required=True, help="dedicated private output directory"
            )
        if cmd == "run":
            sub.add_argument(
                "--metrics-dir", help="optional private textfile directory"
            )
            sub.add_argument(
                "--slack",
                action="store_true",
                help="opt in to direct messages using CW_SLACK_ variables",
            )
    args = p.parse_args(argv)
    if not args.command:
        args = p.parse_args(["demo"])
    if not 0 <= getattr(args, "port", 0) <= 65535:
        p.error("Port out of range.")
    try:
        if args.command == "test":
            return test()
        if args.command == "demo":
            with tempfile.TemporaryDirectory(prefix="cache-watch-") as temp:
                base = Path(temp).resolve()
                source = base / "synthetic"
                source.mkdir()
                demo.populate(source, now())
                serve(source, base / "state", args.port, synthetic=True)
        elif args.command == "run":
            serve(
                source_dir(args.source),
                output_path(args.state),
                args.port,
                metrics=output_path(args.metrics_dir) if args.metrics_dir else None,
                destination=Destination.load() if args.slack else None,
            )
        else:
            data = (
                probe.scan(source_dir(args.source))
                if args.command == "probe"
                else inspect(args)
            )
            print(json.dumps(data, indent=2))
    except ValueError as exc:
        p.error(str(exc))
    except (OSError, sqlite3.Error) as exc:
        p.error(f"{type(exc).__name__}. Check source, local port and permissions.")
    return 0


if __name__ == "__main__":
    os.umask(0o077)
    raise SystemExit(main())
