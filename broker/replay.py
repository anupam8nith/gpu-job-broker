"""Replay 01a_trace.csv through the real Broker on a simulated clock.

    python -m broker.replay data/01a_trace.csv [--out docs/REPLAY.md]

The trace is deliberately imperfect. What this does about it:
  - timestamps with +01:00 / -07:00 offsets are converted to UTC
  - rows are sorted by UTC submit time (some are out of order)
  - exact duplicate rows are treated as client retries: each row gets an
    idempotency key made from its content, so the broker itself drops repeats
  - rows asking for a GPU count no node supports (3, 16) are rejected, as the
    API would reject them, and counted
  - failed and cancelled rows run for actual_minutes and then end that way
    (brief: they count for cost and wait time)
"""

import argparse
import csv
import dataclasses
import hashlib
import logging
import math
from collections import defaultdict

from .clock import iso, parse_ts
from .config import Settings
from .core import InvalidJob
from .cost import BUCKETS
from .service import build_broker, report


def load_trace(path: str):
    rows, notes = [], defaultdict(int)
    with open(path, newline="") as f:
        raw = list(csv.DictReader(f))
    for line_no, r in enumerate(raw, start=2):
        if not r["submitted_at"].endswith("Z"):
            notes["non_utc_timestamps"] += 1
        at = parse_ts(r["submitted_at"])
        # Same moment and same fields -> same key -> the broker treats the copy as a
        # retry. Built from the parsed UTC time, so a copy written with another
        # time-zone offset is still caught.
        fields = [repr(at)] + [v for k, v in r.items() if k != "submitted_at"]
        rows.append(
            {
                "line": line_no,
                "at": at,
                "team": r["team"],
                "gpus": int(r["gpus"]),
                "estimated_minutes": float(r["estimated_minutes"]),
                "actual_minutes": float(r["actual_minutes"]),
                "priority": r["priority"],
                "outcome": r["outcome"],
                "key": hashlib.sha256(",".join(fields).encode()).hexdigest()[:32],
            }
        )
    notes["rows"] = len(rows)
    notes["out_of_order_rows"] = sum(
        1 for a, b in zip(rows, rows[1:], strict=False) if b["at"] < a["at"]
    )
    rows.sort(key=lambda r: r["at"])  # stable sort keeps file order for equal times
    return rows, dict(notes)


def percentile(values: list[float], p: float) -> float:
    """Nearest-rank percentile."""
    if not values:
        return float("nan")
    ordered = sorted(values)
    rank = max(1, math.ceil(p / 100 * len(ordered)))
    return ordered[rank - 1]


def run(rows, settings: Settings) -> dict:
    settings = dataclasses.replace(settings, sim_start=iso(rows[0]["at"]))
    broker = build_broker(settings, ":memory:", ":memory:")
    rejected, duplicates = [], 0
    for r in rows:
        broker.advance_to(r["at"])
        try:
            _, created = broker.submit(
                r["team"],
                r["gpus"],
                r["estimated_minutes"],
                r["priority"],
                key=r["key"],
                run_minutes=r["actual_minutes"],
                final_outcome=r["outcome"],
            )
            duplicates += not created
        except InvalidJob as e:
            rejected.append((r["line"], r["team"], r["gpus"], str(e)))
    while (nxt := broker.next_event_time()) is not None:
        broker.advance_to(nxt)

    jobs = list(broker.jobs.values())
    waits = defaultdict(list)
    for j in jobs:
        if j.started_at is not None:
            minutes = (j.started_at - j.submitted_at) / 60
            waits[j.team].append(minutes)
            waits["(all)"].append(minutes)
            waits[f"(priority {j.priority})"].append(minutes)

    start, end = rows[0]["at"], broker.clock.now() + 1
    costs = report(broker, start, end)
    nodes = broker.node_list()
    return {
        "policy": settings.policy,
        "idle_timeout_min": settings.idle_timeout_min,
        "jobs": len(jobs),
        "duplicates_dropped": duplicates,
        "rejected": rejected,
        "waits": dict(waits),
        "costs": costs,
        "provider_bill": broker.provider.bill(),
        "bucket_totals": {b: sum(c[f"{b}_cost"] for c in costs.values()) for b in BUCKETS},
        "launches": sum(1 for n in nodes if n.provider_id),
        "launch_failures": sum(1 for n in nodes if n.state == "launch_failed"),
        "capacity_errors": broker.store.db.execute(
            "SELECT COUNT(*) FROM events WHERE kind = 'launch_capacity_unavailable'"
        ).fetchone()[0],
        "drains": broker.store.db.execute(
            "SELECT COUNT(*) FROM events WHERE kind = 'node_draining'"
        ).fetchone()[0],
        "finished_at": iso(broker.clock.now()),
    }


def wait_table(result: dict) -> list[str]:
    lines = ["| team | jobs | p50 | p90 | p95 | p99 | max |", "|---|---|---|---|---|---|---|"]
    for team in sorted(result["waits"], key=lambda t: (t.startswith("("), t)):
        w = result["waits"][team]
        cells = " | ".join(f"{percentile(w, p):.1f}" for p in (50, 90, 95, 99, 100))
        lines.append(f"| {team} | {len(w)} | {cells} |")
    return lines


def cost_table(result: dict) -> list[str]:
    head = "| team | GPU-hours | " + " | ".join(BUCKETS) + " | total | efficiency |"
    lines = [head, "|" + "---|" * (len(BUCKETS) + 4)]
    for team, c in result["costs"].items():
        buckets = " | ".join(f"{c[f'{b}_cost']:.2f}" for b in BUCKETS)
        lines.append(
            f"| {team} | {c['gpu_hours']:.1f} | {buckets} | {c['total_cost']:.2f} | "
            f"{c['efficiency']:.2f} |"
        )
    return lines


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("trace")
    parser.add_argument("--out", help="also write the report to this Markdown file")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING)

    rows, notes = load_trace(args.trace)
    base = Settings(seed=args.seed)
    main_run = run(rows, base)
    compare = [run(rows, dataclasses.replace(base, policy=p)) for p in ("fifo", "priority")]
    sweep = [run(rows, dataclasses.replace(base, idle_timeout_min=n)) for n in (2, 30)]

    out = [
        "# Trace replay results",
        "",
        f"Trace: `{args.trace}`. Seed {args.seed}. Times in minutes. Simulated end "
        f"{main_run['finished_at']}.",
        "",
        "## Data problems found and what the replay did",
        "",
        f"- {notes['rows']} rows; {notes.get('non_utc_timestamps', 0)} had non-UTC offsets "
        "(converted to UTC).",
        f"- {notes['out_of_order_rows']} rows were earlier than the row before them (sorted).",
        f"- {main_run['duplicates_dropped']} duplicate rows (same moment and fields, even if "
        "written with another time-zone offset) dropped by the idempotency key.",
        f"- {len(main_run['rejected'])} rows rejected: "
        + "; ".join(f"line {ln} ({t}): {why}" for ln, t, _, why in main_run["rejected"]),
        "",
        f"## Chosen policy: fair share, idle timeout {base.idle_timeout_min:g} min",
        "",
        "Wait time (minutes from submit to start):",
        "",
        *wait_table(main_run),
        "",
        "Cost per team (whole week):",
        "",
        *cost_table(main_run),
        "",
        f"Provider bill: **{main_run['provider_bill']:.2f}**. Launches {main_run['launches']}, "
        f"never-ready launches {main_run['launch_failures']}, CapacityUnavailable errors "
        f"{main_run['capacity_errors']}, nodes drained to free a slot {main_run['drains']}.",
        "",
        "## Comparison",
        "",
        "| run | p50 all | p90 all | p99 all | worst team p90 | total cost | idle cost |",
        "|---|---|---|---|---|---|---|",
    ]
    for r in [main_run, *compare, *sweep]:
        teams = [t for t in r["waits"] if not t.startswith("(")]
        worst = max(teams, key=lambda t: percentile(r["waits"][t], 90))
        a = r["waits"]["(all)"]
        out.append(
            f"| {r['policy']}, idle {r['idle_timeout_min']:g} min | {percentile(a, 50):.1f} | "
            f"{percentile(a, 90):.1f} | {percentile(a, 99):.1f} | {worst} "
            f"{percentile(r['waits'][worst], 90):.1f} | {r['provider_bill']:.2f} | "
            f"{r['bucket_totals']['idle']:.2f} |"
        )
    for r in compare:
        out += ["", f"### Wait time per team, {r['policy']} policy", "", *wait_table(r)]

    text = "\n".join(out) + "\n"
    print(text)
    if args.out:
        with open(args.out, "w") as f:
            f.write(text)


if __name__ == "__main__":
    main()
