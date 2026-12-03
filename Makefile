.PHONY: up down ps logs seed recall durability index-lab bench chaos test charts all

DOCKER := DOCKER_CONFIG=/tmp/docker_cfg docker-compose
PY := .venv/bin/python
PYTEST := .venv/bin/pytest

up:
	$(DOCKER) up -d --build
	@echo "Waiting for HotPath API & CDC worker..."
	@until curl -fsS http://localhost:8000/health >/dev/null 2>&1; do sleep 1; done
	@until curl -fsS http://localhost:8001/health >/dev/null 2>&1; do sleep 1; done
	@echo "HotPath stack is UP! API=http://localhost:8000 Grafana=http://localhost:3000 Prometheus=http://localhost:9090"

down:
	$(DOCKER) down -v

ps:
	$(DOCKER) ps

logs:
	$(DOCKER) logs -f --tail=100

seed:
	$(PY) labs/seed_data.py

recall:
	$(PY) labs/recall_eval.py

durability:
	$(PY) labs/durability_lab.py

index-lab:
	$(PY) labs/index_schema_lab.py

bench:
	$(PY) labs/load_gen.py

chaos:
	$(PY) labs/chaos_drills.py

test:
	$(PYTEST) -v tests/

charts:
	$(PY) labs/generate_charts.py

all: up seed test recall durability index-lab bench chaos charts
