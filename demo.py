"""Generate artificial records directly into a temporary directory."""

import json
import uuid
from datetime import datetime, timezone


def record(t, kind, **payload):
    timestamp = datetime.fromtimestamp(t / 1000, timezone.utc).isoformat(
        timespec="milliseconds"
    )
    return json.dumps(dict(timestamp=timestamp, type=kind, payload=payload)) + "\n"


def populate(source, t):
    session, parent, child = (str(uuid.uuid4()) for _ in range(3))
    for is_child, thread in enumerate((parent, child)):
        turn = str(uuid.uuid4())
        start = t - (55 if is_child else 65) * 1000
        rows = [
            record(
                start - 100,
                "session_meta",
                id=thread,
                session_id=session,
                thread_source="subagent" if is_child else "user",
                parent_thread_id=parent if is_child else None,
                model_provider="example-provider",
            )
        ]
        total = 0
        for idx in range(4 if is_child else 10):
            inp, read = (48000, 43000) if is_child else (42000 + idx * 12000, 6200)
            used = inp + 120
            total += used
            rows.append(
                record(
                    start + 5000 * idx,
                    "token_usage_record",
                    thread_id=thread,
                    turn_id=turn,
                    model="example-model",
                    response_id=f"resp_demo_{is_child}_{idx}",
                    usage={
                        "input_tokens": inp,
                        "cached_input_tokens": read,
                        "output_tokens": 120,
                        "total_tokens": used,
                    },
                    thread_token_usage={"total_tokens": total},
                )
            )
        rows.append(record(t - 14000, "event_msg", type="task_complete", turn_id=turn))
        (source / f"rollout-demo-{is_child}.jsonl").write_text(
            "".join(rows), encoding="utf-8"
        )
