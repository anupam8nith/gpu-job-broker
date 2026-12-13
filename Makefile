PY ?= python3

.PHONY: install lint test replay run image

install:
	$(PY) -m pip install -r requirements-dev.txt

lint:
	$(PY) -m ruff check .
	$(PY) -m ruff format --check .

test:
	$(PY) -m pytest -q

replay:
	$(PY) -m broker.replay data/01a_trace.csv

run:
	$(PY) -m uvicorn broker.api:app --host 0.0.0.0 --port 8000

image:
	docker build -t gpu-job-broker:dev .
