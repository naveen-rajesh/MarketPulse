.PHONY: setup demo up down train drills test lint

setup:
	python -m venv .venv && . .venv/bin/activate && pip install -r requirements-dev.txt

demo:            ## desk: live crypto room + drill room, no Kafka needed
	python -m marketpulse.dashboard

up:              ## full stack: kafka + minio + all services
	docker compose up --build

down:
	docker compose down

train:
	python -m services.train

drills:          ## inject faults, grade the detector
	python -m services.drills

test:
	pytest -q -m "not integration"

lint:
	ruff check .
