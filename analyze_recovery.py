
import json
import statistics
import math
from datetime import datetime
from pathlib import Path

path = Path("telemetry/events.jsonl")
start_marker = Path("/tmp/runtime-recovery-start-line")

if not path.exists():
    raise SystemExit(f"Telemetry file not found: {path}")

if not start_marker.exists():
    raise SystemExit(
        "Start marker not found. The benchmark start line was not recorded."
    )

start_line = int(start_marker.read_text().strip())

events = []

with path.open() as f:
    for index, line in enumerate(f, start=1):
        if index <= start_line:
            continue

        try:
            event = json.loads(line)
            if event.get("instance_id") == "users-inst-001":
                events.append(event)
        except json.JSONDecodeError:
            continue

def parse_time(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))

started = []
completed = []
readiness = []
failed = []

for event in events:
    kind = event.get("event_type")

    if kind == "service.recovery.started":
        started.append(event)
    elif kind == "service.recovery.completed":
        completed.append(event)
    elif kind == "service.recovery.readiness_check.completed":
        readiness.append(event)
    elif kind in (
        "service.recovery.failed",
        "service.recovery.readiness_check.failed",
    ):
        failed.append(event)

pairs = []
pending = list(started)

for end in completed:
    if not pending:
        break

    begin = pending.pop(0)

    total_ms = (
        parse_time(end["timestamp"]) -
        parse_time(begin["timestamp"])
    ).total_seconds() * 1000

    pairs.append(total_ms)

def percentile(values, p):
    values = sorted(values)
    if not values:
        return None
    index = max(0, math.ceil(p * len(values)) - 1)
    return values[index]

print("\n========== RECOVERY BENCHMARK ==========")
print(f"Recovery started:   {len(started)}")
print(f"Recovery completed: {len(completed)}")
print(f"Readiness passed:   {len(readiness)}")
print(f"Recovery failures:  {len(failed)}")
print(f"Matched durations:  {len(pairs)}")

if pairs:
    print(f"Mean:   {statistics.mean(pairs):.3f} ms")
    print(f"Median: {statistics.median(pairs):.3f} ms")
    print(f"P95:    {percentile(pairs, 0.95):.3f} ms")
    print(f"Min:    {min(pairs):.3f} ms")
    print(f"Max:    {max(pairs):.3f} ms")

if len(pairs) != len(completed):
    print("WARNING: Some completed events could not be paired.")

