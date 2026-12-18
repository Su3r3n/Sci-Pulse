.PHONY: up up-full down nuke topics seed init-cdc demo-slice test e2e bench chaos

COMPOSE := docker compose
# Интерпретатор: явный PYTHON= (командная строка или окружение) главнее; иначе python3, если он реально запускается
# (на Windows это часто заглушка Microsoft Store), иначе `py -3`.
ifeq ($(origin PYTHON),undefined)
PYTHON := $(shell python3 -c "" >/dev/null 2>&1 && echo python3 || echo py -3)
endif

# .env читает сам docker compose (подстановка переменных в docker-compose.yml). Make не экспортирует
# весь файл в окружение рецептов (R7); точечно берём только то, что нужно seed.
-include .env
SEED_URL         ?= http://127.0.0.1:8080
REGISTRY_API_KEY ?= scipulse-registry-dev-key-change-me

# B3/R1: /secrets/debezium.properties пишет сам контейнер connect (entrypoint) из DEBEZIUM_DB_*.
up:
	$(COMPOSE) --profile core up -d --wait

# P2c: образ airflow копирует /opt/spark из scipulse/spark, поэтому spark собирается первым.
up-full:
	$(PYTHON) scripts/check_env.py
	$(COMPOSE) --profile core --profile spark build spark
	$(COMPOSE) --profile core --profile full up -d --build --wait

down:
	$(COMPOSE) --profile core --profile full down

nuke:
	$(COMPOSE) --profile core --profile full down -v --remove-orphans

topics:
	$(COMPOSE) --profile core run --rm kafka-init

init-cdc:
	$(COMPOSE) --profile core run --rm connect-init

# M9: проекты ROOT/Rucio/XRootD и их primary-репозитории по ТЗ §4.3 (идемпотентно).
seed:
	SEED_URL='$(SEED_URL)' REGISTRY_API_KEY='$(REGISTRY_API_KEY)' $(PYTHON) reference/seed_registry.py

# M6: spark-задания требуют профиль core (зависимости pg-init, minio-init, ch-init).
# Шаги те же, что у Airflow: /opt/etl/steps.sh (entrypoint образа spark пропускает произвольную команду).
DEMO_RUN := $(COMPOSE) --profile core --profile spark run --rm spark bash /opt/etl/steps.sh

demo-slice:
	$(DEMO_RUN) bronze_ingest --trigger availableNow
	$(DEMO_RUN) bronze_to_silver
	$(DEMO_RUN) enrich_projects
	$(DEMO_RUN) link_entities
	$(DEMO_RUN) dq_silver --run-id demo-silver-$$(date +%Y%m%d%H%M%S) --dag-run-id demo
	$(DEMO_RUN) gold_trends
	$(DEMO_RUN) gold_impact
	$(DEMO_RUN) dq_gold --run-id demo-gold-$$(date +%Y%m%d%H%M%S) --dag-run-id demo

# m13: Go-модули тестируются по одному (корневой go.work не содержит tests/),
# Python-юниты платформы запускаются из platform/spark.
test:
	@for m in services/common-go services/registry-go services/harvester-go services/loadgen-go; do \
		echo "go test $$m"; (cd $$m && go test ./...) || exit 1; \
	done
	$(PYTHON) -m pytest -q platform/spark tests

# Офлайн сквозной срез: harvester --once --offline, затем demo-slice.
e2e:
	$(COMPOSE) --profile core run --rm harvester --once --offline
	$(MAKE) demo-slice

# S5: нагрузка и chaos (локально, не в CI). Аргументы: make bench ARGS="--steps 1000,2500"
bench:
	$(PYTHON) scripts/bench.py $(ARGS)

chaos:
	$(PYTHON) scripts/chaos.py $(ARGS)
