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

## Отчёт junior, попытка 1
STATUS: done
RESULT: Dockerfile (spark -> hb -> airflow:3.0.6-python3.11, openjdk-17, py4j-0.10.9.7), dockerignore, сервисы airflow-init/-scheduler/-api-server/-dag-processor (профили full, ml, без docker.sock, SimpleAuthManager, пул spark 1), YAML-якорь spark-env, image у spark, up-full и demo-slice. `docker compose --profile core --profile full config -q` rc=0; сборку не делал (нет сети/демона).
FILES: platform/airflow/Dockerfile, Dockerfile.dockerignore, docker-compose.yml, .env.example, Makefile
ISSUES: demo-slice запускает `run --rm spark bash /opt/etl/steps.sh <step>` без --entrypoint bash (entrypoint spark пропускает команду; так проходит старый тест "--profile core --profile spark run --rm spark"). Имя py4j zip проверить на стенде. Тома airflow_state/airflow_logs добавлены. Проверить на стенде: права записи файла паролей, healthcheck.
