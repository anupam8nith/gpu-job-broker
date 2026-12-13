from fastapi.testclient import TestClient

from broker.api import create_app


def client_for(make_broker):
    return TestClient(create_app(make_broker()))


def test_submit_get_cancel_over_http(make_broker):
    with client_for(make_broker) as c:
        r = c.post(
            "/jobs",
            json={"team": "vision", "gpus": 1, "estimated_minutes": 30},
            headers={"Idempotency-Key": "k1"},
        )
        assert r.status_code == 201
        job_id = r.json()["id"]
        again = c.post(
            "/jobs",
            json={"team": "vision", "gpus": 1, "estimated_minutes": 30},
            headers={"Idempotency-Key": "k1"},
        )
        assert again.status_code == 200 and again.json()["id"] == job_id
        clash = c.post(
            "/jobs",
            json={"team": "vision", "gpus": 2, "estimated_minutes": 30},
            headers={"Idempotency-Key": "k1"},
        )
        assert clash.status_code == 409
        assert c.get(f"/jobs/{job_id}").json()["state"] == "queued"
        assert c.post(f"/jobs/{job_id}/cancel").json()["state"] == "cancelled"
        assert c.get("/jobs/nope").status_code == 404


def test_validation_errors_are_422(make_broker):
    with client_for(make_broker) as c:
        bad = c.post("/jobs", json={"team": "nlp", "gpus": 3, "estimated_minutes": 60})
        assert bad.status_code == 422
        bad = c.post("/jobs", json={"team": "nlp", "gpus": 1, "estimated_minutes": -1})
        assert bad.status_code == 422


def test_advance_queue_nodes_and_cost_report(make_broker):
    with client_for(make_broker) as c:
        start = c.get("/sim/time").json()["now"]
        c.post("/jobs", json={"team": "speech", "gpus": 8, "estimated_minutes": 60})
        assert len(c.get("/queue").json()) == 1
        assert len(c.get("/nodes").json()) == 1
        end = c.post("/sim/advance", json={"minutes": 120}).json()["now"]
        report = c.get("/reports/cost", params={"from": start, "to": end}).json()
        assert report["teams"]["speech"]["gpu_hours"] == 8.0


def test_health_ready_metrics(make_broker):
    with client_for(make_broker) as c:
        assert c.get("/healthz").status_code == 200
        assert c.get("/readyz").status_code == 200
        c.post("/jobs", json={"team": "vision", "gpus": 1, "estimated_minutes": 30})
        text = c.get("/metrics").text
        assert 'broker_jobs_queued{team="vision"} 1' in text


def test_bad_numbers_and_outcomes_are_rejected(make_broker):
    with client_for(make_broker) as c:
        huge = '{"team": "vision", "gpus": 1, "estimated_minutes": 1e309}'
        r = c.post("/jobs", content=huge, headers={"Content-Type": "application/json"})
        assert r.status_code == 422
        assert c.get("/queue").status_code == 200
        job = c.post("/jobs", json={"team": "vision", "gpus": 1, "estimated_minutes": 30}).json()
        assert c.post(f"/jobs/{job['id']}/complete", json={"outcome": "done"}).status_code == 422
