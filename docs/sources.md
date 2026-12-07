# Источники harvester

Сводка по источникам `services/harvester-go` (флаг `--sources`). Значения по умолчанию и имена env
взяты из `cmd/harvester/main.go`. Офлайн-режим (`--offline`) читает страницы из `data/cache/<источник>/`
без сети.

| Источник | Endpoint | Темп | Повторы | Курсор | Офлайн-кеш | Env |
|---|---|---|---|---|---|---|
| `openalex` | `GET {OPENALEX_BASE_URL}/works`, курсорная пагинация (`cursor`) | `OPENALEX_RATE_LIMIT` запросов/с (по умолчанию 5), дневной бюджет `OPENALEX_DAILY_BUDGET` | нет: 429 и 5xx завершают проход ошибкой | дата сортировки (`publication_date` по умолчанию, `updated_date` на платном плане); упорядоченный | `data/cache/openalex/` | `OPENALEX_BASE_URL`, `OPENALEX_API_KEY`, `OPENALEX_EMAIL`, `OPENALEX_SORT`, `OPENALEX_DAILY_BUDGET`, `OPENALEX_RATE_LIMIT` |
| `arxiv` | OAI-PMH `ListRecords` по наборам, пагинация по `resumptionToken` | не ниже 3 с (`ARXIV_POLITE_DELAY`) | 503 с `Retry-After`, до 5 раз | `datestamp` записи; курсор двигается после всего набора | `data/cache/arxiv/` | `ARXIV_BASE_URL`, `ARXIV_SETS`, `ARXIV_POLITE_DELAY` |
| `inspire` | `GET {INSPIRE_BASE_URL}/literature?q=&size=&fields=`, пагинация по `links.next` | не ниже 1 с (`INSPIRE_POLITE_DELAY`; меньшее значение заменяется на 1 с) | 429 и 503 с `Retry-After`, до 5 раз; `hits.total > 10000` завершает проход ошибкой | `hit.updated`; запрос `du >= YYYY-MM-DD`; курсор двигается после всего job | `data/cache/inspire/` | `INSPIRE_BASE_URL`, `INSPIRE_DEFAULT_QUERY` (по умолчанию `primarch hep-ex`), `INSPIRE_PAGE_SIZE` (100), `INSPIRE_INITIAL_LOOKBACK` (168h) |
| `github`, `gharchive`, `zenodo` | в `--sources` есть, но `buildSources` пока возвращает `unsupported source` | не реализовано | не реализовано | не реализовано | не реализовано | не задано |

Примечания:
- Первый сбор без курсора у INSPIRE берёт `now - INSPIRE_INITIAL_LOOKBACK`. Запрос для проекта строится из
  keywords и topics (`("ROOT" or "RNTuple") and du >= ...`), для общей задачи берётся `INSPIRE_DEFAULT_QUERY`.
- Ключ Kafka у INSPIRE: DOI, если он есть, иначе `inspire:<control_number>`.
- Записи с ошибкой разбора или валидации уходят в `dlq.papers` (см. `internal/pipeline`).
