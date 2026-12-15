# Runbook SciPulse

Три сценария из ТЗ §8.6 (DoD Sprint 3) и перенос старого живого кэша после Волны 1.
Ниже `S` = `docker compose --profile core --profile spark run --rm spark /opt/spark/bin/spark-submit --master "local[*]"`.
Все времена — UTC.

## 1. Провал DQ

Признак: панель «DQ» на дашборде Pipeline Health красная, задача `dq_silver` упала с кодом 1 (код 2 — инфраструктура:
Spark, Iceberg, ClickHouse; смотреть лог задачи).

1. Найти нарушения:
   `SELECT * FROM ops_dq_results WHERE success = 0 AND ts > now() - INTERVAL 1 DAY ORDER BY ts DESC`.
   В `observed` есть счётчик и область проверки (`scope=all` или `since=… lookback_h=…`).
2. Исправить маппинг или правило, затем перезапустить гейт и ветку gold:
   `airflow tasks clear scipulse_etl -t dq_silver -s <дата> --downstream`.
3. **Нарушение только `row_count_change`, а рост легитимный** (подключили источник, бэкфилл). Упавший прогон базой не
   становится, поэтому сам гейт не позеленеет. Владелец подтверждает новую базу одним прогоном (ADR-005, дополнение 1):
   `dq_run.py --suites silver_papers --run-id manual-<дата> --dag-run-id manual --accept-row-count --approved-by <кто>`.
   Проверить в `ops_dq_results` строку `row_count_change` с `approved_by=<кто> accepted=1`, затем шаг 2.
   Порог не менять ради одного случая: он в `platform/dq/thresholds.yaml`.
4. `--run-id` должен быть уникален на каждую попытку (например, `dag_run_id` + `try_number`), иначе успешный ретрай
   исключается из базы вместе с упавшей попыткой.

## 2. Replay из DLQ

1. Найти причину: `SELECT reason, count() FROM ops_dlq_events WHERE ts > now() - INTERVAL 1 DAY GROUP BY reason`.
2. Добавить именованное правило в `internal/replay/` harvester с тестом.
3. Проверить вхолостую: `harvester replay-dlq --reason <код> --since <RFC3339> --dry-run`, просмотреть вывод.
4. Повторить без `--dry-run`. Следующий запуск DAG `scipulse_etl` доведёт записи до silver.

## 3. Расхождение сверки

Признак: alert по `ops_reconciliation` (читать с `FINAL`), `status = 'loss'` (в ClickHouse меньше, чем в bronze) или
`'duplicate'` (больше).

1. Найти причину: `system.kafka_consumers` (исключения, отставание) и lag группы `ch_live_papers` в Prometheus.
   Устранить её (consumer group не сбрасывать: это даст двойной счёт).
2. Пересчитать час из bronze: `S /opt/spark/jobs/reconcile.py --repair --hour 'YYYY-MM-DD HH:00'`.
   - Чинится только закрытый час, и закрытость проверяется **по каждому топику** `raw.papers.*`: час должен кончаться не
     меньше чем за 15 минут до новейшего сообщения этого топика в bronze. Если один топик отстаёт, или у топика есть строки
     в ClickHouse, но нет сообщений в bronze за этот час, отказ с кодом 1, ничего не меняется: подождать, пока топик догонит.
     Из ClickHouse удаляются только строки перестраиваемых топиков, а не весь час.
   - Два `--repair` одновременно не запускать: stage-таблица общая.
   - Если команда упала после удаления часа, повторить `--repair` для того же часа: stage сохраняется.
3. Повторная сверка окна: `S /opt/spark/jobs/reconcile.py --window 'S..E'`, статус часа должен стать `ok`.

## Бэкфилл OpenAlex из снапшота

Снапшот CC0 обновляется раз в квартал, без ключа: `https://openalex.s3.amazonaws.com/` (с 2026 года works лежат в
`data/jsonl/works/updated_date=YYYY-MM-DD/part_NNNN.gz`, список файлов с размерами в `data/jsonl/works/manifest.json`;
старая раскладка `data/works/` заморожена в `legacy-data/`). Весь снапшот works около 675 ГБ, партиции за месяц 185-325 ГБ,
один файл около 660 МБ и 315 тыс. работ. Фильтра по теме при скачивании нет: качаются файлы целиком, тема отбирается джобой.

1. Скачать нужные файлы в `data/backfill/<срез>/` (папка в `.gitignore`, в контейнере `/opt/airflow/data/backfill`, только чтение):
   `curl -sS --fail -o data/backfill/<срез>/updated_date=<дата>/part_0000.gz https://openalex.s3.amazonaws.com/data/jsonl/works/updated_date=<дата>/part_0000.gz`.
2. Запустить DAG `backfill_openalex` с параметрами `snapshot_path=<срез>`, `filter` (например `topics.id:T10048`, тема
   «Particle physics theoretical and experimental studies»), `month` (`YYYY-MM` по `publication_date` или пусто) и `approved_by`,
   если новый объём silver выходит за порог `row_count_change` (раздел 1, п. 3).
3. Повторный запуск с теми же параметрами должен дать `written=0` и не изменить контрольные суммы:
   silver: `steps.sh backfill_openalex --checksum-only` (с теми же `SNAPSHOT_PATH`, `FILTER` в env), печатает `checksum=<count>:<xor>`;
   витрина: `SELECT count(), groupBitXor(cityHash64(month, topic_l1, topic_l2, papers, avg_citations, papers_with_code)) FROM scipulse.dm_research_trends`.
4. Статьи раньше 1970 года остаются в silver, но в витрины не попадают: `month` в ClickHouse типа `Date` (`common.MART_MIN_DATE`).

## Пересоздание озера (Iceberg) и checkpoint bronze

`bronze_ingest` хранит свою позицию в Kafka в checkpoint: по умолчанию `s3a://warehouse/_checkpoints/bronze` (переменная `BRONZE_CHECKPOINT`).
Если таблицы озера пересоздали (например, очистили бакет `warehouse` или удалили таблицы), а checkpoint остался, `bronze_ingest`
молча пропустит все старые сообщения: он считает их уже прочитанными, а `rows_out` будет 0. Симптом: темы Kafka полны, а в bronze пусто
или не хватает строк. Лечение: вместе с таблицами удалить и checkpoint bronze (`_checkpoints/bronze` в бакете `warehouse`), затем запустить
`bronze_ingest` заново. Слой интеграционных тестов (`tests/integration/`) при сбросе озера (`IT_RESET_LAKE=1`) делает это сам.

## Перенос старого живого кэша

После Волны 1 онлайн-сбор писал ответы API в `data/cache/<src>/<sha256>.json.gz`, рядом с фикстурами
(`01_valid_*`, `02_invalid_*`, `03_corrupt.*`). С Волны 2 живой кэш пишется в `data/cache/live/<src>/`, а `--offline`
читает только файлы прямо в `data/cache/<src>/`. Старые файлы там остались и офлайн-прогон их читает: счётчики демо
(3 OpenAlex + 2 arXiv + 11 в `dlq.papers`) расходятся, растёт память.

Остановить harvester (`docker compose stop harvester`), затем из корня репозитория перенести старый кэш (или удалить его,
если он не нужен). Фикстуры — файлы `0*_*` — остаются на месте.

bash:

```bash
for d in data/cache/*/; do
  src=$(basename "$d"); [ "$src" = live ] && continue
  mkdir -p "data/cache/live/$src"
  find "$d" -maxdepth 1 -type f ! -name '0*_*' -exec mv -n {} "data/cache/live/$src/" \;
done
# удалить вместо переноса:
# find data/cache -mindepth 2 -maxdepth 2 -type f ! -name '0*_*' -print -delete
```

PowerShell:

```powershell
Get-ChildItem data\cache -Directory | Where-Object Name -ne 'live' | ForEach-Object {
  $dst = Join-Path 'data\cache\live' $_.Name
  New-Item -ItemType Directory -Force $dst | Out-Null
  Get-ChildItem $_.FullName -File | Where-Object Name -notlike '0*_*' | Move-Item -Destination $dst
}
# удалить вместо переноса:
# Get-ChildItem data\cache -Directory | Where-Object Name -ne 'live' |
#   ForEach-Object { Get-ChildItem $_.FullName -File | Where-Object Name -notlike '0*_*' | Remove-Item }
```

Проверка: в `data/cache/<src>/` остались только `0*_*`; `harvester --once --offline` снова даёт 3 + 2 + 11.

## Нагрузка и chaos (S5)

Только на стенде, не в CI. Нужен поднятый `core` + `full`; фоновая нагрузка loadgen 40 соб/с идёт всегда, стресс — только по команде.

```bash
make bench                           # или: python scripts/bench.py [--steps 1000,5000] [--docker-stats]
make chaos ARGS="--only C1,C3"       # или: python scripts/chaos.py --only C1,C3
curl -s http://127.0.0.1:8084/api/v1/status                                      # состояние loadgen
curl -s -X DELETE http://127.0.0.1:8084/api/v1/stress-test                       # аварийно остановить стресс
```

- Скрипты останавливают сервисы только через `docker compose stop|kill|start`; тома не трогаются. Если скрипт прерван посреди
  сбоя, поднять остановленный сервис: `docker compose --profile core --profile full start <kafka|connect|clickhouse>`.
- Результаты: `docs/benchmarks/{bench,chaos}.md`, `bench.csv`, `chaos_log.csv` (разметка сбоев для части 2).
- **C3 (ClickHouse остановлен) может потерять блок Kafka engine** (~1 с потока, `docs/benchmarks/chaos.md`, «История»): после
  старта ClickHouse проверить сверку за окно сбоя (`steps.sh reconcile --window 'S..E'`, статусы в `ops_reconciliation`)
  и при `loss`/`duplicate` выполнить `--repair` по часу (раздел 3).
- harvester держит `GOMEMLIMIT=96MiB` при `mem_limit 128m`; если живой проход снова получит OOM (код 137), уменьшить
  `HARVESTER_BATCH_MAX_BYTES` (8 МБ по умолчанию) или `INSPIRE_PAGE_SIZE`.
- Бенчмарк пишет до 1,25 млн событий на ступень в `load.synthetic` и `bench_events` (TTL 1 день): после длинных серий место
  освобождается само через сутки.
