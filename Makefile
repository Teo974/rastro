# Developer entry points. Windows users: use the dev container (or WSL2).
PYTHON ?= python3
VENV   ?= .venv
BIN    := $(VENV)/bin
export RASTRO_SPARK_UI ?= false

.PHONY: setup demo test test-all lint format up up-airflow stream-kafka down clean

setup:            ## create .venv and install rastro with every extra
	$(PYTHON) -m venv $(VENV)
	$(BIN)/pip install --upgrade pip
	$(BIN)/pip install -e ".[dev]"

demo:             ## simulate -> lake -> distributed trace -> quality -> marts -> evaluation
	$(BIN)/rastro demo

test:             ## fast tests (no Spark, no Postgres, no Airflow)
	$(BIN)/pytest -m "not spark and not postgres and not airflow"

test-all:         ## everything that can run here (Spark needs Java 17+)
	$(BIN)/pytest --cov

lint:             ## style, lint and strict types
	$(BIN)/ruff check .
	$(BIN)/ruff format --check .
	$(BIN)/mypy

format:
	$(BIN)/ruff check --fix .
	$(BIN)/ruff format .

up:               ## Kafka (KRaft) + Postgres, topics created
	docker compose up -d --wait kafka postgres
	docker compose up kafka-init

up-airflow: up    ## ...plus Airflow on http://localhost:8080
	@[ "$$(uname)" = "Linux" ] && echo "AIRFLOW_UID=$$(id -u)" > .env || true
	docker compose --profile airflow up -d --build airflow

stream-kafka:     ## live demo: replay 3 days into Kafka at 720x while Spark streams them
	$(BIN)/rastro simulate --fresh
	$(BIN)/rastro simulate --kafka --speedup 720 --skip-landing & \
	RASTRO_PG_DSN=postgresql://rastro:rastro@localhost:5432/rastro $(BIN)/rastro stream --source kafka

down:
	docker compose --profile airflow down -v

clean:
	rm -rf data reports spark-warehouse metastore_db .pytest_cache .mypy_cache .ruff_cache .coverage
