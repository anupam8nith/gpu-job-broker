from broker.models import READY, TERMINATED

from .conftest import MIN, AlwaysFull


def alive(b):
    return [n for n in b.node_list() if n.alive]


def test_job_starts_once_its_node_is_ready(make_broker):
    b = make_broker()
    t0 = b.clock.now()
    job, _ = b.submit("vision", 4, 60)
    assert len(alive(b)) == 1 and job.state == "queued"
    b.advance_to(t0 + 8 * MIN)
    assert job.state == "running"
    assert 4 * MIN <= job.started_at - t0 <= 8 * MIN


def test_jobs_are_packed_onto_existing_nodes(make_broker):
    b = make_broker()
    b.submit("vision", 4, 60)
    b.advance_to(b.clock.now() + 9 * MIN)
    for _ in range(3):
        b.submit("vision", 1, 30)
    vision_nodes = [n for n in alive(b) if n.team == "vision"]
    assert len(vision_nodes) <= 2


def test_teams_never_share_a_node(make_broker):
    b = make_broker()
    b.submit("vision", 1, 30)
    b.submit("speech", 1, 30)
    b.advance_to(b.clock.now() + 9 * MIN)
    for node in alive(b):
        teams = {j.team for j in b._jobs_on(node)}
        assert teams <= {node.team}


def test_node_cap_is_respected(make_broker):
    b = make_broker(max_nodes=3)
    for team in ("a", "b", "c", "d", "e"):
        b.submit(team, 8, 60)
    assert len(alive(b)) <= 3


def test_provider_outage_keeps_service_working(make_broker):
    b = make_broker()
    full = AlwaysFull(b.provider)
    b.provider = full
    job, _ = b.submit("vision", 1, 30)
    b.advance_to(b.clock.now() + 30 * MIN)
    assert job.state == "queued"  # waits; does not fail
    assert any(not b.breaker.allows(t, b.clock.now()) for t in ("gpu-s", "gpu-m", "gpu-l"))
    assert full.calls < 30  # breaker stops us hammering the provider
    b.provider = full.real  # capacity returns
    b.advance_to(b.clock.now() + 30 * MIN)
    assert job.state in ("running", "succeeded")


def test_idle_node_is_reaped_after_timeout(make_broker):
    b = make_broker(idle_timeout_min=10)
    job, _ = b.submit("vision", 1, 5)
    b.advance_to(b.clock.now() + 9 * MIN)
    node = b.nodes[job.node_id]
    b.advance_to(job.started_at + 5 * MIN + 9 * MIN)
    assert node.state == READY  # idle 9 minutes: kept
    b.advance_to(job.started_at + 5 * MIN + 10 * MIN)
    assert node.state == TERMINATED


def test_team_without_a_node_gets_a_slot_at_the_cap(make_broker):
    b = make_broker(max_nodes=2)
    for _ in range(4):
        b.submit("vision", 8, 600)  # vision takes both slots with long jobs
    b.advance_to(b.clock.now() + 9 * MIN)
    assert {n.team for n in alive(b)} == {"vision"}
    late, _ = b.submit("speech", 1, 30)
    assert any(n.draining for n in alive(b))  # one vision node stops taking work
    b.advance_to(b.clock.now() + 700 * MIN)
    vision_waiting = [j for j in b.jobs.values() if j.team == "vision" and j.started_at]
    assert late.started_at is not None
    # speech started before the vision jobs that were queued behind the drain
    assert late.started_at < max(j.started_at for j in vision_waiting)


def test_fair_share_serves_the_smaller_team_first(make_broker):
    b = make_broker(max_nodes=1)
    first, _ = b.submit("vision", 8, 60)
    b.advance_to(b.clock.now() + 9 * MIN)
    for _ in range(3):
        b.submit("vision", 8, 60)
    order = [j.team for j in b.queue()]
    b.submit("speech", 8, 60)
    order = [j.team for j in b.queue()]
    assert order[0] == "speech"  # vision already holds 8 GPUs, speech holds none


def test_aging_lifts_old_low_priority_jobs(make_broker):
    b = make_broker(max_nodes=1, aging_step_min=30)
    t0 = b.clock.now()
    b.submit("vision", 8, 600)  # occupies the only node
    low, _ = b.submit("vision", 8, 60, "low")
    b.advance_to(t0 + 61 * MIN)
    high, _ = b.submit("vision", 8, 60, "high")
    assert [j.id for j in b.queue()][:2] == [low.id, high.id]  # low has aged to high, and is older


def test_freed_slot_goes_to_the_team_without_a_node_under_fifo(make_broker):
    # Review finding: under fifo the drained slot went straight back to the big team.
    b = make_broker(max_nodes=2, policy="fifo")
    t0 = b.clock.now()
    for _ in range(6):
        b.submit("vision", 8, 600)
    b.advance_to(t0 + 9 * MIN)
    small, _ = b.submit("speech", 1, 30)
    b.advance_to(t0 + 700 * MIN)
    assert small.started_at is not None
    assert small.started_at - small.submitted_at < 620 * MIN  # one vision job's length


def test_big_job_is_not_starved_by_smaller_jobs_of_its_team(make_broker):
    # Review finding: small jobs kept filling the node, so the 8-GPU job never ran.
    b = make_broker(max_nodes=1)
    t0 = b.clock.now()
    b.submit("vision", 1, 60)
    b.advance_to(t0 + 9 * MIN)
    big, _ = b.submit("vision", 8, 60, priority="high")
    for i in range(1, 145):  # a 1-GPU low job every 10 minutes for a day
        b.advance_to(t0 + 9 * MIN + i * 10 * MIN)
        b.submit("vision", 1, 30, priority="low")
    assert big.started_at is not None
