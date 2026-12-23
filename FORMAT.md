# Local usage records

The engine consumes a specific JSON Lines layout for local Codex sessions. Compatibility depends on the records your client writes. It does not require an account, a network connection, or any Python package outside the standard library. It supports Python 3.11+ on POSIX systems with `os.pread` and `O_NOFOLLOW`, such as macOS and Linux.

**No accepted records means cache usage is unknown.** Some clients emit only `token_count` snapshots. Others omit response IDs or cache counts. Do not display 0% for these cases. An explicit `cached_input_tokens` value of `0` on an accepted response is a measured zero.

## A minimal synthetic file

Use a regular file named `rollout-example.jsonl` directly in the chosen input directory or under `YYYY/MM/DD`. Each line must end with a newline. The first line identifies the thread. A response must name that same thread. This entire example is synthetic and uses a clock fixed at the start of 2000.

```jsonl
{"timestamp":"2000-01-01T00:00:00Z","type":"session_meta","payload":{"id":"00000000-0000-4000-8000-000000000001","model_provider":"example-provider"}}
{"timestamp":"2000-01-01T00:00:01Z","type":"token_usage_record","payload":{"thread_id":"00000000-0000-4000-8000-000000000001","turn_id":"00000000-0000-4000-8000-000000000002","response_id":"resp_demo1","model":"example-model","usage":{"input_tokens":10000,"cached_input_tokens":8000,"cache_write_input_tokens":0,"output_tokens":250,"total_tokens":10250}}}
```

Save those lines in a new, empty directory called `example`. Run the following from the directory containing `engine.py`. Use the fixed clock below for these records, since a current clock would put them outside the initial 36-hour window.

```python
from pathlib import Path
import sqlite3
import engine

db = sqlite3.connect(":memory:")
start = 946684800000
stats = engine.tick(db, Path("example"), live_after_ms=start, now_ms=start + 2000)
print(stats["inserted"])
print(tuple(db.execute("SELECT inp, read, out FROM usage").fetchone()))
db.close()
```

Expected output is one accepted record and `(10000, 8000, 250)`. The weighted cache read fraction is 80%. The remaining 2,000 input tokens include any new content. The measurements alone cannot establish waste, financial cost, quota consumption, or the cause of a change.

Run `python3 -B watch.py test` from the project root. The tests use only synthetic inputs, temporary directories and loopback connections.

## Recognized layout

The parser selects metadata from bytes. It expects top-level fields in the order `timestamp`, optional numeric `ordinal`, `type`, `payload`. Use UTF-8 JSON Lines and ISO 8601 timestamps with a time zone. Use the exact key spellings shown above. Extra payload fields are skipped. Keep the header below 1 MiB and a usage line at or below 64 KiB. Incomplete final lines wait for the next append.

| Field | How the engine handles it |
| --- | --- |
| `session_meta.id` and `thread_id` | Canonical lowercase UUIDs, version 4 or 7. Copied responses belonging to another thread never enter the ledger. |
| `response_id` | `resp_` followed by 1–140 ASCII letters, digits, underscores or hyphens. A hash deduplicates responses across all files in one database. Conflicting values are flagged. |
| `usage` | Nonnegative integers of at most 15 digits. Input must be positive, cached input cannot exceed input, and total must equal input plus output. Invalid or missing mandatory counts exclude the entire response from the weighted fraction. |
| `cache_write_input_tokens` and `reasoning_output_tokens` | Optional. An unknown write count is stored as SQL NULL and flagged. Reasoning is a breakdown of output. |
| `turn_id`, `model` and header `model_provider` | Required for continuous detection. A valid response missing these can count toward usage with an `unclassified` quality flag. Model and provider labels start with an ASCII letter or digit and allow up to 79 more letters, digits, periods, underscores, colons or hyphens. |
| Optional context | Canonical session, parent and root turn IDs, the thread source category and cumulative thread totals help group and check responses. Cumulative totals are never added to the ledger. |

`compacted` starts a new segment. The corresponding `event_msg` completion for `ContextCompaction` within one second is folded into that boundary. An unmatched completion is treated conservatively as a possible boundary. The event discriminator `type` must come first in the event payload. Unknown event types are ignored. Tool and message bodies are skipped.

## Reading and interpreting results

Use one dedicated SQLite writer per input directory. `engine.init(conn)` creates the schema. `engine.tick(conn, source, live_after_ms, now_ms)` also initializes it and commits checkpoints with the observations. Times are Unix milliseconds. Keep the same database and activation time across restarts. For a silent initial backfill, pass `2**60` as the activation time until the scan succeeds and the backlog drains. Then store one real activation time for subsequent calls. The engine only records notification eligibility. It never sends messages.

- Check `ok`, `status`, `last_success_ms`, `last_event_ms`, `backlog_bytes`, `partial` and `invalid` before interpreting a chart. A successful scan can contain zero valid responses. `stale` describes a missing or old observation or a scan failure. Read `quality.kind` for problems such as `invalid_header`, `missing_id`, `unknown_write`, `invalid_usage` and `tail_limited`. An incompatible record layout may be ignored entirely.
- Calculate the weighted fraction with `SUM(read) * 1.0 / NULLIF(SUM(inp), 0)` on `usage`. Include warm-up rows. Cached input is already part of input. Missing data should remain blank.
- Rules A and B skip the first two responses of a continuous segment. Boundaries include activation, thread or file changes, model or provider changes, turns, compaction, errors, over 15 minutes of inactivity, and an input decline greater than 30%. A requires three consecutive inputs of at least 32,000 each with reads below 20% each. B requires five nondecreasing inputs, growth of at least 32,000, final input at least 96,000, read range at most 2,048 and weighted reads below 50%.
- Only a fully live A/B window whose newest observation is at most 120 seconds old can become eligible. Related A/B signals share an episode. Rule C is a separate silent observation across turns, including warm-up. It requires at least five observations in the trailing ten minutes, at least 500,000 input tokens outside cache and weighted reads below 50%. Three consecutive valid observations at or above 80% close an episode. Silence alone never implies recovery.

## Limits and privacy

Use a trusted, private input tree. A symlink used as the source root is rejected. Symlink files and symlink date directories are skipped. Final file opens use `O_NOFOLLOW` and require a regular file. Keep the input and its parent directories under your control. The engine is intended for append-only logs. It detects common rotations and truncations using file identity and sampled bytes. It cannot guarantee detection of arbitrary in-place edits.

A newly seen large file contributes at most its last 8 MiB after the header. A poll checks up to 4,096 file stats, reads up to 64 files and processes up to 16 MiB. Old inactive dates rotate in six groups. Large backlogs, delayed records, oversized lines or unsupported formats can leave gaps. A late response can contribute to totals without revising past episode decisions.

Keep the database private. It contains local thread and turn identifiers, model labels, times, counts and checkpoint metadata. Response IDs and paths are hashed. Hashes do not make the ledger anonymous. The host application owns retention of usage, quality, marker and episode rows. Only internal scanner state expires automatically.
