"""Bounded format check. Output only fixed counters and shape flags."""

import os
import stat
from collections import Counter
from pathlib import Path

import engine


def paths(folder, depth=0):
    with os.scandir(folder) as entries:
        for entry in entries:
            if entry.is_symlink():
                continue
            if (
                entry.is_file(follow_symlinks=False)
                and entry.name.startswith("rollout-")
                and entry.name.endswith(".jsonl")
            ):
                yield Path(entry.path)
            if (
                depth < 3
                and entry.name.isdigit()
                and len(entry.name) == (4 if depth == 0 else 2)
                and entry.is_dir(follow_symlinks=False)
            ):
                yield from paths(entry.path, depth + 1)


def scan(source):
    counts = Counter()
    missing = Counter()
    # Only sizes and modification times are inspected when selecting files.
    from itertools import islice

    candidates = sorted(
        islice(paths(source), 4096),
        key=lambda p: p.stat(follow_symlinks=False).st_mtime_ns,
        reverse=True,
    )
    for path in candidates[:8]:
        try:
            with os.fdopen(
                os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
            ) as stream:
                st = os.fstat(stream.fileno())
                if not stat.S_ISREG(st.st_mode):
                    continue
                counts["sampled_files"] += 1
                head = stream.readline(engine.MAX_LINE + 1)
                try:
                    meta = (
                        engine._identity(head, "sample")
                        if len(head) <= engine.MAX_LINE
                        else {}
                    )
                except (ValueError, IndexError, TypeError, KeyError):
                    meta = {}
                if meta:
                    counts["recognized_headers"] += 1
                if st.st_size > engine.MAX_LINE:
                    stream.seek(st.st_size - engine.MAX_LINE)
                    stream.readline(engine.MAX_LINE)
                for line in stream.read(engine.MAX_LINE).splitlines(keepends=True):
                    if not line.endswith(b"\n"):
                        continue
                    match = engine.HEADER.match(line)
                    if not match:
                        counts["unrecognized_lines"] += 1
                        continue
                    if match[2] == b"event_msg":
                        tag = engine.TAG.match(line[match.end() : match.end() + 128])
                        if tag and tag[1] == b"token_count":
                            counts["token_count"] += 1
                    elif match[2] == b"token_count":
                        counts["token_count"] += 1
                    if match[2] != b"token_usage_record":
                        continue
                    counts["token_usage_record"] += 1
                    if len(line) > 65536:
                        counts["oversized_usage"] += 1
                        continue
                    try:
                        p = engine._fields(line, match, engine.USAGE)
                        u = p.get("usage", {})
                        for key in (
                            "input_tokens",
                            "cached_input_tokens",
                            "output_tokens",
                            "total_tokens",
                        ):
                            if u.get(key) is None:
                                missing[key] += 1
                        if not meta:
                            continue
                        _, kind, data = engine._parse(line, meta, 0, 2**60)
                        if kind != "usage":
                            continue
                        if not (
                            data["inp"]
                            and data["read"] is not None
                            and data["read"] <= data["inp"]
                            and data["out"] is not None
                            and data["inp"] + data["out"] == data["total"]
                        ):
                            continue
                        counts["usable"] += 1
                        if data["model"] and data["turn"] and meta["provider"]:
                            counts["classifiable"] += 1
                    except (
                        ValueError,
                        TypeError,
                        KeyError,
                        IndexError,
                        OverflowError,
                        OSError,
                    ):
                        counts["unrecognized_usage"] += 1
        except OSError:
            counts["read_errors"] += 1
    if counts["classifiable"]:
        result = "compatible_sample"
    elif counts["usable"]:
        result = "totals_only"
    elif counts["token_usage_record"]:
        result = "incompatible_or_incomplete"
    elif counts["token_count"]:
        result = "token_count_only"
    elif counts["read_errors"]:
        result = "read_error"
    elif counts["sampled_files"] and not counts["recognized_headers"]:
        result = "unrecognized_header"
    else:
        result = "no_usage_in_sample"
    return dict(result=result, counts=dict(counts), missing_or_invalid=dict(missing))
