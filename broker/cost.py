"""Cost report: GPU-hours and cost per team for a time window.

Attribution rule: every node belongs to exactly one team (the Security rule),
so the team that owns a node pays its whole bill, idle time included. The bill
is split into buckets so Finance can see *why* it costs what it costs:

    used         GPUs requested by running jobs x time x node price per GPU
    stranded     free GPUs on a node that is running at least one job
    idle         node ready but running nothing (waiting for the reaper)
    startup      launch until ready (billed by the provider, no work possible)
    failed       nodes that never became ready
    minimum      top-up to the provider's 10-minute minimum for short-lived nodes

used + stranded + idle + startup + failed + minimum = what the provider bills.
A test checks that.
"""

from collections import defaultdict

from .models import LAUNCH_FAILED
from .provider import MIN_BILL_S

BUCKETS = ("used", "stranded", "idle", "startup", "failed", "minimum")


def _overlap(a0: float, a1: float, b0: float, b1: float) -> float:
    return max(0.0, min(a1, b1) - max(a0, b0))


def _union_length(intervals: list[tuple[float, float]]) -> float:
    total, cur_start, cur_end = 0.0, None, None
    for s, e in sorted(intervals):
        if cur_end is None or s > cur_end:
            if cur_end is not None:
                total += cur_end - cur_start
            cur_start, cur_end = s, e
        else:
            cur_end = max(cur_end, e)
    if cur_end is not None:
        total += cur_end - cur_start
    return total


def cost_report(nodes, runs, start: float, end: float, now: float) -> dict:
    """nodes: Node objects. runs: rows with node_id, gpus, started_at, ended_at."""
    runs_by_node = defaultdict(list)
    for r in runs:
        runs_by_node[r["node_id"]].append(r)

    teams: dict[str, dict] = defaultdict(lambda: {"gpu_hours": 0.0, **dict.fromkeys(BUCKETS, 0.0)})
    for node in nodes:
        if node.launched_at is None or node.provider_id is None:
            continue
        price_s = node.price_per_hour / 3600
        per_gpu_s = price_s / node.gpus
        life_end = node.ended_at if node.ended_at is not None else now
        t = teams[node.team]

        if node.state == LAUNCH_FAILED or node.ready_at is None:
            bucket = "failed" if node.state == LAUNCH_FAILED else "startup"
            t[bucket] += _overlap(node.launched_at, life_end, start, end) * price_s
        else:
            t["startup"] += _overlap(node.launched_at, node.ready_at, start, end) * price_s
            w0, w1 = max(node.ready_at, start), min(life_end, end)  # ready life inside window
            if w1 > w0:
                used_gpu_s = 0.0
                busy = []
                for r in runs_by_node[node.id]:
                    r_end = r["ended_at"] if r["ended_at"] is not None else now
                    s, e = max(r["started_at"], w0), min(r_end, w1)
                    if e > s:
                        used_gpu_s += r["gpus"] * (e - s)
                        busy.append((s, e))
                busy_s = _union_length(busy)
                t["gpu_hours"] += used_gpu_s / 3600
                t["used"] += used_gpu_s * per_gpu_s
                t["stranded"] += (busy_s * node.gpus - used_gpu_s) * per_gpu_s
                t["idle"] += ((w1 - w0) - busy_s) * price_s

        # The provider's 10-minute minimum is charged when the node ends.
        if node.ended_at is not None and start <= node.ended_at < end:
            life = node.ended_at - node.launched_at
            if life < MIN_BILL_S:
                t["minimum"] += (MIN_BILL_S - life) * price_s

    result = {}
    for team, t in sorted(teams.items()):
        total = sum(t[b] for b in BUCKETS)
        result[team] = {
            "gpu_hours": round(t["gpu_hours"], 3),
            **{f"{b}_cost": round(t[b], 2) for b in BUCKETS},
            "total_cost": round(total, 2),
            "efficiency": round(t["used"] / total, 3) if total else None,
        }
    return result
