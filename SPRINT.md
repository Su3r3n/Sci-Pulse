# Спринт: Волна 2, S3 раунд 2 (INSPIRE, replay-dlq, JMX, M3, M6, Airflow, Grafana)
ТЗ: docs/plans/wave2-plan.md#1-задачи ; детали: docs/plans/wave2-s3-round3-spec.md
План: проверен (архитектор opus, спека утверждена владельцем: «все по рекомендациям»; ревью плана средней ролью не делалось)
Ветка: claude/upbeat-goodall-bw07ld (правила git проекта: коммит и пуш только по явной команде владельца)
Полная проверка: на стенде владельца (Ubuntu): docker build airflow и grafana, make nuke && make up-full, ручной запуск DAG scipulse_etl

- [r] C3. Источник INSPIRE | тип: code | риск: обычный | ревью: optional | зависит: нет | исп.: coder-1
- [ ] C2. harvester replay-dlq | тип: code | риск: обычный | ревью: required | зависит: C3 | исп.: coder-1
- [ ] C7. JMX-агент Debezium | тип: code | риск: обычный | ревью: optional | зависит: нет | исп.: coder-1
- [x] M3. accept-row-count только рост | тип: code | риск: данные | ревью: required | зависит: нет | исп.: coder-2
- [x] M6. check_repair_allowed в _repair | тип: code | риск: данные | ревью: required | зависит: M3 | исп.: coder-2
- [ ] P2a. steps.sh, maintenance.py, rows_out | тип: code | риск: обычный | ревью: optional | зависит: M6 | исп.: coder-2
- [ ] P2b. DAG и scipulse_lib | тип: code | риск: обычный | ревью: required | зависит: P2a | исп.: coder-2
- [ ] P2c. Образ Airflow, compose, Makefile | тип: code | риск: обычный | ревью: optional | зависит: P2b | исп.: coder-2
- [ ] P4a. Представления CH, гранты, job connect | тип: code | риск: обычный | ревью: optional | зависит: нет | исп.: coder-2
- [ ] P4b. Образ Grafana и блок compose | тип: code | риск: обычный | ревью: optional | зависит: P2c | исп.: coder-2
- [ ] P4c. Правила алертов | тип: code | риск: обычный | ревью: optional | зависит: P4a | исп.: coder-2
- [ ] P4d. Четыре дашборда | тип: code | риск: обычный | ревью: optional | зависит: P4a | исп.: coder-2
- [h] H1. Живая проверка на стенде | тип: human | зависит: P2c, P4d
