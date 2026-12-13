import pytest

from broker.service import report

from .conftest import MIN


def run_some_work(b):
    t0 = b.clock.now()
    for team, gpus, minutes in [
        ("vision", 1, 30),
        ("vision", 2, 50),
        ("speech", 8, 90),
        ("nlp", 4, 20),
        ("nlp", 1, 200),
    ]:
        b.submit(team, gpus, minutes)
    b.advance_to(t0 + 6 * 60 * MIN)
    return t0


def test_team_costs_add_up_to_the_provider_bill(make_broker):
    b = make_broker()
    t0 = run_some_work(b)
    teams = report(b, t0, b.clock.now() + 1)
    assert sum(t["total_cost"] for t in teams.values()) == pytest.approx(
        b.provider.bill(), abs=0.05
    )


def test_cost_windows_add_up(make_broker):
    b = make_broker()
    t0 = run_some_work(b)
    t1, t2 = t0 + 45 * MIN, b.clock.now() + 1
    whole = report(b, t0, t2)
    first, second = report(b, t0, t1), report(b, t1, t2)
    for team in whole:
        split = first.get(team, {}).get("total_cost", 0) + second.get(team, {}).get("total_cost", 0)
        assert split == pytest.approx(whole[team]["total_cost"], abs=0.05)


def test_gpu_hours_are_requested_gpus_times_hours(make_broker):
    b = make_broker()
    t0 = b.clock.now()
    b.submit("speech", 8, 90)
    b.advance_to(t0 + 4 * 60 * MIN)
    assert report(b, t0, b.clock.now())["speech"]["gpu_hours"] == pytest.approx(12.0)


def test_restart_loses_nothing(make_broker):
    b = make_broker()
    t0 = b.clock.now()
    for team, gpus, minutes in [("vision", 1, 30), ("speech", 8, 300), ("nlp", 2, 120)]:
        b.submit(team, gpus, minutes)
    b.advance_to(t0 + 60 * MIN)
    before_jobs = {j.id: (j.state, j.node_id, j.started_at) for j in b.jobs.values()}
    before_nodes = {n.id: (n.state, n.provider_id) for n in b.node_list()}
    before_cost = report(b, t0, b.clock.now())
    before_now = b.clock.now()

    b2 = make_broker()  # "restart": new objects, same files
    assert b2.clock.now() == before_now  # simulated time resumes where it stopped
    assert {j.id: (j.state, j.node_id, j.started_at) for j in b2.jobs.values()} == before_jobs
    assert {n.id: (n.state, n.provider_id) for n in b2.node_list()} == before_nodes
    assert report(b2, t0, b2.clock.now()) == before_cost

    b2.advance_to(t0 + 10 * 60 * MIN)
    assert all(j.state == "succeeded" for j in b2.jobs.values())


def test_crash_between_launch_intent_and_result_is_repaired(make_broker):
    b = make_broker()
    from broker.models import Node

    # Simulate a crash: the intent row was saved and the provider launched the
    # node, but the broker died before storing the provider id.
    node = Node(id="node-99999", team="vision", type="gpu-s", launched_at=b.clock.now())
    with b.store.tx():
        b.store.save_node(node)
    b.provider.launch_node("gpu-s", client_token="node-99999")
    # And an intent whose launch never happened.
    ghost = Node(id="node-88888", team="vision", type="gpu-s", launched_at=b.clock.now())
    with b.store.tx():
        b.store.save_node(ghost)

    b2 = make_broker()
    assert b2.nodes["node-99999"].provider_id is not None  # adopted by client token
    assert "node-88888" not in b2.nodes  # nothing was launched, row removed


def test_unknown_provider_node_is_terminated_and_kept_on_the_books(make_broker):
    b = make_broker()
    b.provider.launch_node("gpu-l", client_token="not-ours")
    b2 = make_broker()
    orphans = [n for n in b2.node_list() if n.team == "_orphan"]
    assert len(orphans) == 1 and orphans[0].state == "terminated"
