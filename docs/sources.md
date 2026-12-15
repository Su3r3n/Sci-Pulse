# Источники harvester

Сводка по источникам `services/harvester-go` (флаг `--sources`). Значения по умолчанию и имена env
взяты из `cmd/harvester/main.go`. Офлайн-режим (`--offline`) читает страницы из `data/cache/<источник>/`
без сети.

| Источник | Endpoint | Темп | Повторы | Курсор | Офлайн-кеш | Env |
|---|---|---|---|---|---|---|
| `openalex` | `GET {OPENALEX_BASE_URL}/works`, курсорная пагинация (`cursor`) | `OPENALEX_RATE_LIMIT` запросов/с (по умолчанию 5), дневной бюджет `OPENALEX_DAILY_BUDGET` | нет: 429 и 5xx завершают проход ошибкой | дата сортировки (`publication_date` по умолчанию, `updated_date` на платном плане); упорядоченный | `data/cache/openalex/` | `OPENALEX_BASE_URL`, `OPENALEX_API_KEY`, `OPENALEX_EMAIL`, `OPENALEX_SORT`, `OPENALEX_DAILY_BUDGET`, `OPENALEX_RATE_LIMIT` |
| `arxiv` | OAI-PMH `ListRecords` по наборам, пагинация по `resumptionToken` | не ниже 3 с (`ARXIV_POLITE_DELAY`) | 503 с `Retry-After`, до 5 раз | `datestamp` записи; курсор двигается после всего набора | `data/cache/arxiv/` | `ARXIV_BASE_URL`, `ARXIV_SETS`, `ARXIV_POLITE_DELAY` |
| `inspire` | `GET {INSPIRE_BASE_URL}/literature?q=&size=&fields=`, пагинация по `links.next` | не ниже 1 с (`INSPIRE_POLITE_DELAY`; меньшее значение заменяется на 1 с) | 429 и 503 с `Retry-After`, до 5 раз; `hits.total > 10000` завершает проход ошибкой | `hit.updated`; запрос `du >= YYYY-MM-DD`; курсор двигается после всего job | `data/cache/inspire/` | `INSPIRE_BASE_URL`, `INSPIRE_DEFAULT_QUERY` (по умолчанию `primarch hep-ex`), `INSPIRE_PAGE_SIZE` (25: страница из 100 записей со списками авторов коллабораций доходила до 32 МБ, OOM при 128m), `INSPIRE_INITIAL_LOOKBACK` (168h) |
| `github` | на каждый репозиторий job: `GET {GITHUB_BASE_URL}/repos/{owner}/{name}`, затем `.../releases?per_page=100` и следующие страницы `&page=N`, пока страница полная (до 10 страниц, 1000 релизов); релизы запрашиваются, если репозиторий ответил 200 или 304 | токен-бакет `GITHUB_RATE_LIMIT` запросов/с (по умолчанию 1, всплеск 5), дневной бюджет `GITHUB_DAILY_BUDGET` (0: без потолка); тратят бюджет 200 и 404, 304 не тратит | 429, 503 и 403 с `Retry-After`: до 5 раз; 403 с `X-RateLimit-Remaining: 0` и прочие не-2xx завершают проход ошибкой; 404 одного репозитория уходит в `dlq.code` (`http_404`), проход идёт дальше | время загрузки (RFC3339 UTC); курсор двигается после всего job; без `job.Repos` запросов нет | `data/cache/github/` (массив = релизы, объект с `full_name` = репозиторий, `Not Found` = 404, остальное = `parse_error`) | `GITHUB_BASE_URL` (`https://api.github.com`), `GITHUB_TOKEN` (без него warn, лимит 60/ч), `GITHUB_RATE_LIMIT` (1), `GITHUB_DAILY_BUDGET` (0) |
| `zenodo` | `GET {ZENODO_BASE_URL}/records?q=related.identifier:"https://github.com/<repo>"&size=&sort=mostrecent`, пагинация по `links.next`; с курсором к запросу добавляется `AND updated:["<since>" TO *]` (значение в кавычках: без них `:` и `+` в дате ломают запрос и Zenodo находит все записи) | не ниже 1 с (`ZENODO_POLITE_DELAY`; меньшее значение заменяется на 1 с) | 429, 502, 503, 504 (с `Retry-After`, без него 5 с) и таймаут запроса (пауза 5 с), всего до 5 повторов; прочие не-200 завершают проход ошибкой | `hit.updated`; курсор двигается после всего job; без `job.Repos` запросов нет | `data/cache/zenodo/` (страница поиска как есть; нечитаемая страница даёт запись с `parse_error`) | `ZENODO_BASE_URL` (`https://zenodo.org/api`), `ZENODO_PAGE_SIZE` (25, больше 25 не бывает: анонимный Zenodo отвечает 400), `ZENODO_POLITE_DELAY` (1s) |
| `gharchive` | в `--sources` есть, но `buildSources` пока возвращает `unsupported source` | S6 | S6 | S6 | S6 | S6 |

Примечания:
- Первый сбор без курсора у INSPIRE берёт `now - INSPIRE_INITIAL_LOOKBACK`. Запрос для проекта строится только из
  keywords (`("ROOT" or "RNTuple") and du >= ...`); topics не ищутся (как фразы по полному тексту давали ~6000 записей в неделю,
  решение владельца 2026-12-15). Проект без keywords задачи INSPIRE не получает; для общей задачи берётся `INSPIRE_DEFAULT_QUERY`.
- Ключ Kafka у INSPIRE: DOI, если он есть, иначе `inspire:<control_number>`.
- Записи с ошибкой разбора или валидации уходят в `dlq.papers` (см. `internal/pipeline`).
- `github` и `zenodo` не входят в `--sources` по умолчанию: их включают явно (`--sources openalex,arxiv,inspire,github,zenodo`)
  после проверки на живом API. Записи идут в `raw.code.github` (subject `raw.code.github-<имя записи>`, два типа: `RepoSnapshot`
  и `Release`) и `raw.code.zenodo`; ошибки уходят в `dlq.code`. Ключ Kafka: `repo_full_name` у github, `record_doi` у zenodo.
- Заголовок `If-None-Match` у github ставится, только если в `http_etags` есть ETag и в живом кеше лежит тело ответа.
  На 304 тело берётся из кеша и выдаётся заново с новой датой загрузки, поэтому снапшот получается ежедневным.
- Запрос Zenodo (`related.identifier`) и формат поля `relation` (`relation` или `relation_type.id`) нужно сверить с живым API.
