import pytest

from broker.core import InvalidJob, KeyConflict
from broker.models import IllegalTransition

from .conftest import MIN


def test_submit_returns_queued_job(make_broker):
    b = make_broker()
    job, created = b.submit("vision", 1, 30)
    assert created and job.state == "queued" and job.id == "job-000001"


def test_same_idempotency_key_does_not_create_two_jobs(make_broker):
    b = make_broker()
    first, created1 = b.submit("nlp", 2, 45, "high", key="abc")
    again, created2 = b.submit("nlp", 2, 45, "high", key="abc")
    assert created1 and not created2
    assert again.id == first.id
    assert len(b.jobs) == 1


def test_same_key_different_body_is_a_conflict(make_broker):
    b = make_broker()
    b.submit("nlp", 2, 45, key="abc")
    with pytest.raises(KeyConflict):
        b.submit("nlp", 4, 45, key="abc")


def test_keys_are_scoped_per_team(make_broker):
    b = make_broker()
    a, _ = b.submit("nlp", 2, 45, key="abc")
    c, created = b.submit("vision", 2, 45, key="abc")
    assert created and a.id != c.id


@pytest.mark.parametrize("gpus", [0, 3, 16])
def test_gpu_counts_no_node_supports_are_rejected(make_broker, gpus):
    with pytest.raises(InvalidJob):
        make_broker().submit("nlp", gpus, 60)


def test_lifecycle_queued_running_succeeded(make_broker):
    b = make_broker()
    job, _ = b.submit("vision", 1, 30)
    b.advance_to(b.clock.now() + 9 * MIN)  # nodes are ready within 8 minutes
    assert job.state == "running"
    b.advance_to(job.started_at + 30 * MIN)
    assert job.state == "succeeded"


def test_cancel_queued_and_running_and_finished(make_broker):
    b = make_broker()
    queued, _ = b.submit("vision", 1, 30)
    b.cancel(queued.id)
    assert queued.state == "cancelled"
    assert b.cancel(queued.id).state == "cancelled"  # idempotent

    running, _ = b.submit("vision", 1, 30)
    b.advance_to(b.clock.now() + 9 * MIN)
    assert running.state == "running"
    node = b.nodes[running.node_id]
    b.cancel(running.id)
    assert running.state == "cancelled"
    assert b.free_gpus(node) == node.gpus


def test_report_completion_early(make_broker):
    b = make_broker()
    job, _ = b.submit("vision", 1, 120)
    b.advance_to(b.clock.now() + 9 * MIN)
    b.complete(job.id, "failed")
    assert job.state == "failed"


def test_illegal_transition_is_refused(make_broker):
    b = make_broker()
    job, _ = b.submit("vision", 1, 30)
    with pytest.raises(IllegalTransition):
        job.move_to("succeeded")  # queued -> succeeded skips running
