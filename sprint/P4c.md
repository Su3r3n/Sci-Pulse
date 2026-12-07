TASK: P4c — правила алертов
TYPE: code
GOAL: 10 оповещений Grafana по таблице спеки.
CONTEXT: docs/plans/wave2-s3-round3-spec.md, раздел 2 «Алерты». Контакт-пойнты не провижинятся: только примерный файл alerting/contact-points.telegram.yml.example (решение владельца).
FILES: platform/grafana/provisioning/alerting/rules.yml, platform/grafana/provisioning/alerting/contact-points.telegram.yml.example
INTERFACES: папка SciPulse, группа scipulse, интервал 1m, title и uid, for и noData — по таблице; condition ссылается на существующий refId.
TEST CASES: раздел 4 спеки «Дашборды и алерты».
DOD:
- [ ] ровно 10 правил, YAML валиден
CHECK: python -c "import yaml;d=yaml.safe_load(open('platform/grafana/provisioning/alerting/rules.yml'));print(sum(len(g['rules']) for g in d['groups']))"
TESTS FIRST: yes
REVIEW: optional
DEPENDS ON: P4a
