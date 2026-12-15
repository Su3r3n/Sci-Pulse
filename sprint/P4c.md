TASK: P4c — правила алертов
TYPE: code
GOAL: МИНИМУМ (решение владельца): 6 оповещений из таблицы спеки: HarvesterDown, ConsumerLagHigh, DlqRateHigh, MartStale, DqFailed, ReconMismatch. Остальные 4 (SourceStale, NoNewPapers, CdcDisconnected, EtlRunFailed) отложены.
CONTEXT: docs/plans/wave2-s3-round3-spec.md, раздел 2 «Алерты». Контакт-пойнты не провижинятся: только примерный файл alerting/contact-points.telegram.yml.example (решение владельца).
FILES: platform/grafana/provisioning/alerting/rules.yml, platform/grafana/provisioning/alerting/contact-points.telegram.yml.example
INTERFACES: папка SciPulse, группа scipulse, интервал 1m, title и uid, for и noData — по таблице; condition ссылается на существующий refId.
TEST CASES: раздел 4 спеки «Дашборды и алерты».
DOD:
- [ ] ровно 6 правил, YAML валиден
CHECK: python -c "import yaml;d=yaml.safe_load(open('platform/grafana/provisioning/alerting/rules.yml'));print(sum(len(g['rules']) for g in d['groups']))"
TESTS FIRST: yes
REVIEW: optional
DEPENDS ON: P4a

## Отчёт junior, попытка 1
STATUS: done
RESULT: rules.yml: папка SciPulse, группа scipulse, 1m, 6 правил (A запрос, B reduce last, C threshold, condition=C). Добавлен example контакт-пойнта Telegram без секретов.
FILES: platform/grafana/provisioning/alerting/rules.yml, platform/grafana/provisioning/alerting/contact-points.telegram.yml.example
ISSUES: test_compose_has_no_gf_install_plugins красный (GF_INSTALL_PLUGINS в docker-compose.yml, файл другого агента); остальные 30 тестов зелёные (pytest tests/test_grafana_config.py, chdb из venv). Коммит не делался по правилам владельца.
