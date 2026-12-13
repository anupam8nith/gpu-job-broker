from broker import replay
from broker.config import Settings
from broker.core import InvalidJob


def max_alive(nodes_intervals):
    events = sorted([(s, 1) for s, _ in nodes_intervals] + [(e, -1) for _, e in nodes_intervals])
    cur = peak = 0
    for _, step in events:
        cur += step
        peak = max(peak, cur)
    return peak


def test_trace_replay_smoke():
    rows, notes = replay.load_trace("data/01a_trace.csv")
    assert notes["rows"] == 494
    assert notes["non_utc_timestamps"] == 15
    result = replay.run(rows, Settings())
    assert result["duplicates_dropped"] == 14
    assert len(result["rejected"]) == 2
    assert result["jobs"] == 494 - 14 - 2
    assert len(result["waits"]["(all)"]) == result["jobs"]  # every valid job ran
    team_total = sum(c["total_cost"] for c in result["costs"].values())
    assert abs(team_total - result["provider_bill"]) < 1.0
    # Perfect packing with zero idle would cost about 2,250; anything lower is a bug.
    assert result["provider_bill"] > 2250


def test_replay_never_exceeds_the_node_cap():
    rows, _ = replay.load_trace("data/01a_trace.csv")
    settings = Settings()
    import dataclasses

    from broker.clock import iso
    from broker.service import build_broker

    b = build_broker(
        dataclasses.replace(settings, sim_start=iso(rows[0]["at"])), ":memory:", ":memory:"
    )
    for r in rows[:200]:
        b.advance_to(r["at"])
        try:
            b.submit(
                r["team"],
                r["gpus"],
                r["estimated_minutes"],
                r["priority"],
                key=r["key"],
                run_minutes=r["actual_minutes"],
            )
        except InvalidJob:  # the two bad GPU counts
            pass
    intervals = [(n.launched_at, n.ended_at or b.clock.now()) for n in b.node_list()]
    # A node is "alive" from launch until terminated; at most 10 at once.
    assert max_alive(intervals) <= 10
