TASK: P2c — образ Airflow, compose, Makefile
TYPE: code
GOAL: сервисы Airflow в профилях full/ml без Docker-сокета, цели up-full и demo-slice.
CONTEXT: docs/plans/wave2-s3-round3-spec.md, раздел 1 «P2» (образ, compose, Makefile). Образ apache/airflow:3.0.6-python3.11 уже скачан владельцем. Вход в UI по паролю из AIRFLOW_ADMIN_USER/PASSWORD (SimpleAuthManager).
FILES: platform/airflow/Dockerfile, platform/airflow/Dockerfile.dockerignore, docker-compose.yml (сервисы airflow-*, image у spark), .env.example, Makefile
INTERFACES: сервисы airflow-init, -scheduler (3584m), -api-server (768m, 127.0.0.1:8089), -dag-processor (384m); пул spark на 1 слот; py4j zip путь проверить командой из спеки на стенде.
IMPLEMENTATION NOTES: секретов в файлы не писать; docker build в песочнице без сети — только docker compose config и разбор Dockerfile.
TEST CASES: docker compose --profile full config проходит; в compose нет docker.sock; у сервисов профили full и ml.
DOD:
- [ ] docker compose config проходит для профилей core, full
- [ ] up-full и demo-slice в Makefile
CHECK: docker compose --profile core --profile full config -q
TESTS FIRST: no
REVIEW: optional
DEPENDS ON: P2b
