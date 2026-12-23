# Контракты событий

Справочник по Avro-схемам из `contracts/` (ТЗ §3). Схемы зарегистрированы в Schema Registry скриптом
`scripts/init_registry.sh` (сервис `registry-init`) с режимом совместимости `BACKWARD`: глобально и на каждом subject.
Совместимость проверяет CI (job `contracts`, `scripts/ci_contracts_compat.py`, ТЗ §10.3, S3-1).

Обозначения в таблицах полей:
- **Обяз.** — «да»: поле всегда заполнено; «nullable»: тип `["null", T]` и `default: null`; «массив»: пустой список допустим.
- **Default** — значение по умолчанию из схемы; прочерк означает, что default нет и поле обязательное.
- Типы времени: `ts-millis` — `long` с `logicalType: timestamp-millis` (миллисекунды UTC), `ts-micros` — `timestamp-micros`.

## Сводка

| Контракт | Файл | Топик | Ключ Kafka | Subject в Schema Registry | Совместимость |
|---|---|---|---|---|---|
| `paper.v1` | `contracts/paper.v1.avsc` | `raw.papers.openalex`, `raw.papers.arxiv`, `raw.papers.inspire` | нормализованный `doi`, иначе `source:source_id` | `raw.papers.openalex-value`, `raw.papers.arxiv-value`, `raw.papers.inspire-value` | BACKWARD |
| `repo_snapshot.v1` | `contracts/repo_snapshot.v1.avsc` | `raw.code.github` | `repo_full_name` | `raw.code.github-org.scipulse.v1.RepoSnapshot` | BACKWARD |
| `release.v1` | `contracts/release.v1.avsc` | `raw.code.github` | `repo_full_name` | `raw.code.github-org.scipulse.v1.Release` | BACKWARD |
| `code_event.v1` | `contracts/code_event.v1.avsc` | `raw.code.events` | `event_id` | `raw.code.events-value` | BACKWARD |
| `software_record.v1` | `contracts/software_record.v1.avsc` | `raw.code.zenodo` | `record_doi` | `raw.code.zenodo-value` | BACKWARD |
| `dlq_envelope.v1` | `contracts/dlq_envelope.v1.avsc` | `dlq.papers`, `dlq.code` | исходный ключ записи | `dlq.papers-value`, `dlq.code-value` | BACKWARD |
| `synthetic_event.v1` | `contracts/synthetic_event.v1.avsc` | `load.synthetic` | без ключа | `load.synthetic-value` | BACKWARD |

Общие правила:
- Ключ Kafka — обычная строка UTF-8, не Avro (ТЗ §3.4). Ключ DLQ наследует исходный, чтобы replay вернул запись в ту же партицию.
- Топики с одним контрактом используют `TopicNameStrategy` (`<topic>-value`). В `raw.code.github` два контракта, поэтому там
  `TopicRecordNameStrategy`: subject = `raw.code.github-<namespace>.<имя записи>`.
- Namespace всех схем — `org.scipulse.v1`. Число партиций и retention топиков — в ТЗ §2.2.
- Строки CDC (`cdc.registry.public.*`) не имеют `.avsc`: их схему создаёт Debezium (ТЗ §3.1).

## paper.v1

Работа из OpenAlex, arXiv или INSPIRE. Запись Avro: `Paper`. Три subject-а делят одну схему. Поля `comments` и `journal_ref`
нужны правилу связывания R1: оно ищет ссылки на GitHub в `abstract`, `comments` и `journal_ref`.

| Поле | Тип | Обяз. | Default | Смысл |
|---|---|---|---|---|
| `source` | enum `Source`: `openalex`, `arxiv`, `inspire` | да | — | Источник записи. |
| `source_id` | string | да | — | Идентификатор работы в источнике. |
| `doi` | string | nullable | `null` | DOI в нормальной форме: нижний регистр, без префикса `https://doi.org/`. |
| `arxiv_id` | string | nullable | `null` | Идентификатор arXiv, если он известен. |
| `title` | string | да | — | Название работы. |
| `abstract` | string | nullable | `null` | Аннотация. |
| `comments` | string | nullable | `null` | Поле `comments` из arXiv (искать ссылки на GitHub). |
| `journal_ref` | string | nullable | `null` | Поле `journal-ref` из arXiv (искать ссылки на GitHub). |
| `authors` | array of `Author` | массив | `[]` | Авторы; пустой список harvester отправляет в DLQ (`no_authors`). |
| `topics` | array of string | массив | `[]` | Темы работы по классификации источника. |
| `published_at` | ts-millis | да | — | Дата публикации; в будущем не допускается (`future_published_at`). |
| `updated_at` | ts-millis | да | — | Дата последнего обновления в источнике. |
| `cited_by_count` | int | nullable | `null` | Число цитирований на момент сбора. |
| `links` | array of `Link` | массив | `[]` | Ссылки на работу. |
| `ingested_at` | ts-millis | да | — | Время сбора записи harvester-ом. |

Вложенная запись `Author` (элемент `authors`):

| Поле | Тип | Обяз. | Default | Смысл |
|---|---|---|---|---|
| `name` | string | да | — | Имя автора. |
| `orcid` | string | nullable | `null` | ORCID автора. |
| `affiliations` | array of string | массив | `[]` | Аффилиации автора (подаются в правило R3). |

Вложенная запись `Link` (элемент `links`):

| Поле | Тип | Обяз. | Default | Смысл |
|---|---|---|---|---|
| `url` | string | да | — | Адрес ссылки. |
| `kind` | string | да | — | Вид ссылки: `landing`, `pdf`, `code` (GitHub, извлечённый harvester), `other`. |

## repo_snapshot.v1

Ежедневный снимок репозитория GitHub. Запись Avro: `RepoSnapshot`.

| Поле | Тип | Обяз. | Default | Смысл |
|---|---|---|---|---|
| `repo_full_name` | string | да | — | Имя репозитория `owner/name`; ключ Kafka. |
| `stars` | int | да | — | Число звёзд. |
| `forks` | int | да | — | Число форков. |
| `open_issues` | int | да | — | Число открытых issues. |
| `archived` | boolean | да | — | Репозиторий архивирован. |
| `pushed_at` | ts-millis | да | — | Время последнего push. |
| `snapshot_at` | ts-millis | да | — | Время снимка. |

## release.v1

Релиз репозитория GitHub. Запись Avro: `Release`. Идёт в тот же топик `raw.code.github`, что и `repo_snapshot.v1`.

| Поле | Тип | Обяз. | Default | Смысл |
|---|---|---|---|---|
| `repo_full_name` | string | да | — | Имя репозитория `owner/name`; ключ Kafka. |
| `tag` | string | да | — | Тег релиза. |
| `name` | string | nullable | `null` | Название релиза. |
| `published_at` | ts-millis | да | — | Время публикации релиза. |
| `prerelease` | boolean | да | — | Признак пререлиза. |
| `fetched_at` | ts-millis | да | — | Время загрузки релиза harvester-ом. |

## code_event.v1

Событие GitHub (harvester или replay GH Archive). Запись Avro: `CodeEvent`.

| Поле | Тип | Обяз. | Default | Смысл |
|---|---|---|---|---|
| `event_id` | string | да | — | Идентификатор события; ключ Kafka. Дубли при повторе часа снимает `MERGE` по нему в silver. |
| `type` | enum `CodeEventType`: `Push`, `Release`, `Watch`, `Issues`, `PullRequest`, `Fork` | да | — | Тип события. |
| `repo_full_name` | string | да | — | Репозиторий события, `owner/name`. |
| `actor_login` | string | nullable | `null` | Логин автора события. |
| `created_at` | ts-millis | да | — | Время события в источнике. |
| `replayed_at` | ts-millis | да | — | Время, когда событие отправлено в Kafka. |
| `source_hour` | string | да | — | Час файла-источника (для GH Archive `YYYY-MM-DD-H`). |

## software_record.v1

Запись Zenodo, связанная с репозиторием. Запись Avro: `SoftwareRecord`.

| Поле | Тип | Обяз. | Default | Смысл |
|---|---|---|---|---|
| `record_doi` | string | да | — | DOI записи Zenodo; ключ Kafka. |
| `concept_doi` | string | nullable | `null` | DOI концепции (общий для всех версий). |
| `version` | string | nullable | `null` | Версия ПО. |
| `title` | string | да | — | Название записи. |
| `published_at` | ts-millis | да | — | Дата публикации записи. |
| `related_identifiers` | array of `RelatedIdentifier` | массив | `[]` | Связанные идентификаторы. |
| `repo_full_name` | string | nullable | `null` | Репозиторий GitHub, найденный в связанных идентификаторах. |

Вложенная запись `RelatedIdentifier` (элемент `related_identifiers`):

| Поле | Тип | Обяз. | Default | Смысл |
|---|---|---|---|---|
| `relation` | string | да | — | Тип связи (например `isSupplementTo`). |
| `scheme` | string | да | — | Схема идентификатора (`url`, `doi`, ...). |
| `identifier` | string | да | — | Сам идентификатор. |

## dlq_envelope.v1

Конверт для записей, которые не прошли обработку. Запись Avro: `DlqEnvelope`. Тот же контракт у `dlq.papers` и `dlq.code`.

| Поле | Тип | Обяз. | Default | Смысл |
|---|---|---|---|---|
| `reason` | string | да | — | Код причины: `parse_error`, `missing_source_id`, `missing_title`, `missing_published_at`, `bad_doi`, `future_published_at`, `no_authors`, `schema_error`, `http_404`. |
| `stage` | enum `DlqStage`: `fetch`, `parse`, `map`, `validate`, `serialize`, `produce` | да | — | Стадия, на которой запись отклонена. |
| `source` | string | да | — | Источник записи (`openalex`, `github`, ...). |
| `original_topic` | string | да | — | Топик, в который запись должна была попасть. |
| `original_key` | string | nullable | `null` | Исходный ключ Kafka; replay возвращает запись с ним же. |
| `payload` | bytes | да | — | Сырая запись источника; достаточно для replay. |
| `error` | string | да | — | Текст ошибки. |
| `failed_at` | ts-millis | да | — | Время отказа. |
| `attempt` | int | да | `0` | Номер попытки replay. |
| `rule_applied` | string | nullable | `null` | Правило, по которому replay исправил запись (заполняет replay). |

## synthetic_event.v1

Синтетическая нагрузка (S5). Запись Avro: `SyntheticEvent`. Читает только ClickHouse (`synthetic_queue`); gold и silver
синтетику не видят (проверка изоляции: `scripts/bench.py --isolation-only`).

| Поле | Тип | Обяз. | Default | Смысл |
|---|---|---|---|---|
| `event_type` | string | да | — | Тип синтетического события. |
| `country` | string | да | — | Код страны. |
| `latency_ms` | int | да | — | Задержка в миллисекундах. |
| `bytes` | int | да | — | Размер события в байтах. |
| `produced_at` | ts-micros | да | — | Время создания события в loadgen (микросекунды UTC); по нему считается задержка до записи в ClickHouse. |
| `synthetic` | boolean | да | `true` | Признак синтетики, всегда `true`. |

## Правила эволюции

Режим `BACKWARD`: читатель с новой схемой читает данные, записанные по старой.

| Изменение | В v1 | Почему |
|---|---|---|
| Новое nullable-поле с `default: null` | можно | Новый читатель получит `null` для старых данных. |
| Новое поле с default (например, `attempt`) | можно | То же; default берётся при чтении старых данных. |
| Новое значение в конце enum | можно | Старые данные его не содержат. |
| Удалить обязательное поле, сменить тип, переименовать без alias | нельзя | CI краснеет (job `contracts`). |
| Новое обязательное поле без default | нельзя | Старые данные нечем заполнить. |
| Ломающее изменение | только через v2 | Новый файл (`paper.v2.avsc`) и новый subject; v1 живёт, пока потребители не переедут. |

Как проверяется:
- Job `contracts` в `.github/workflows/ci.yml` поднимает Kafka и Schema Registry, регистрирует версии схем из базы сравнения
  (`origin/<целевая ветка>` для pull request, `git merge-base origin/main HEAD` для push) и вызывает
  `POST /compatibility/subjects/<subject>/versions/latest` для текущей версии каждого subject-а.
- В CI-реестре subject-ы ставятся в `FULL` (BACKWARD и FORWARD): один BACKWARD пропускает удаление поля. Режим стенда остаётся `BACKWARD`. Поэтому CI строже стенда: например, новый символ enum без `default` в enum покрасит CI, хотя реестр стенда его примет; добавляйте символы enum с `default`.
- Список subject-ов `scripts/ci_contracts_compat.py` берёт из `scripts/init_registry.sh` (строки `register_subject`), поэтому
  новый subject достаточно добавить в одном месте.
- Схема, которой нет в базе сравнения (новый файл), пропускается: сравнивать не с чем.
- После изменения схемы добавьте поле в таблицу этого файла: `tests/test_contracts_doc.py` падает, если поле схемы не описано.
