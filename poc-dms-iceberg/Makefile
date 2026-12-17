ROOT := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))
VENV := $(ROOT).venv
export PYTHONPATH := $(ROOT)
export AWS_ACCESS_KEY_ID ?= test
export AWS_SECRET_ACCESS_KEY ?= test
export AWS_DEFAULT_REGION ?= us-east-1
export AWS_ENDPOINT_URL ?= http://127.0.0.1:4566
export POC_PG_DSN ?= host=127.0.0.1 port=5433 dbname=spei user=spei password=spei
export POC_STAGING_BUCKET ?= poc-dms-staging
# Prefer the system engine when Docker Desktop's socket is absent.
export DOCKER_HOST ?= unix:///var/run/docker.sock

PY := $(VENV)/bin/python
PIP := $(VENV)/bin/pip

.PHONY: help up down wait seed deps test bulk mutate flush merge parity demo clean

help:
	@echo "Targets: up down deps test bulk mutate flush merge parity demo clean"

up:
	chmod +x scripts/localstack-init.sh
	docker compose up -d
	$(MAKE) wait

down:
	docker compose down -v

wait:
	$(PY) scripts/wait_ready.py

deps:
	python3 -m venv $(VENV)
	$(PIP) install -q -U pip
	$(PIP) install -q -r requirements.txt

test:
	$(PY) -m pytest -q -p no:cacheprovider tests

bulk:
	$(PY) scripts/bulk_load.py

mutate:
	$(PY) scripts/mutate.py

flush:
	$(PY) -m dms_sim.publish

merge:
	$(PY) scripts/run_merge.py


parity:
	$(PY) scripts/assert_parity.py

demo: deps
	$(MAKE) down
	$(MAKE) clean
	$(MAKE) up
	$(MAKE) test bulk mutate flush merge parity
	@echo "Demo complete."

clean:
	rm -rf warehouse/* staging/cdc .aws-sam __pycache__ .pytest_cache
	find . -type d -name __pycache__ -prune -exec rm -rf {} + 2>/dev/null || true
	mkdir -p warehouse staging
	touch warehouse/.gitkeep staging/.gitkeep
