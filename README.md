# SciPulse

[![CI](https://github.com/Su3r3n/Sci-Pulse/actions/workflows/ci.yml/badge.svg)](https://github.com/Su3r3n/Sci-Pulse/actions/workflows/ci.yml)
![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)
![Spark 3.5](https://img.shields.io/badge/Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![ClickHouse](https://img.shields.io/badge/ClickHouse-24.8-FFCC01?logo=clickhouse&logoColor=black)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**An event-driven data platform that tracks scientific publications and the open-source software behind them.**

SciPulse follows high-energy-physics software projects (ROOT, Rucio, XRootD and any project you register) and
answers questions like *"which papers mention this project?"*, *"how active is its code base?"* and *"what is trending
in the field this month?"*. It harvests six public sources, streams everything through Kafka with schema-checked
Avro contracts, builds an Apache Iceberg lakehouse with Spark, and serves analytical marts from ClickHouse to
Grafana: a real-time path in seconds and a batch path orchestrated by Airflow.

The whole platform (about 20 containers) runs locally with one `docker compose` command, and it was load-tested,
chaos-tested and verified end to end on a clean stack.

## Highlights

- **Streaming and batch in one system.** Live events reach ClickHouse through the Kafka engine within seconds;
  the batch path (bronze → silver → gold) builds the analytical marts, and a daily reconciliation job compares
  real-time and batch paper counts.
- **Contracts first.** Seven Avro schemas in Schema Registry; CI rejects any change that breaks compatibility.
  Every store has exactly one writer, and services exchange data through Kafka.
- **Change data capture.** The Go registry API writes to Postgres; Debezium streams the changes to Kafka and
  ClickHouse keeps an up-to-date replica of the registry.
- **Reliable ingestion.** The Go harvester uses an idempotent Kafka producer (`acks=all`), per-source cursors,
  rate limiting and retries. Invalid records go to a dead-letter queue with reason codes and can be replayed.
- **Data quality as a gate.** Airflow stops the pipeline when uniqueness, value-range, referential (orphan) or
  row-count checks fail. Accepting an expected change needs an explicit, audited approval.
- **Observability.** Prometheus metrics in every service, 5 Grafana dashboards and 10 alert rules whose thresholds
  come from the benchmark.
- **Tested under failure.** A Go load generator and five chaos scenarios (Kafka, Kafka Connect, ClickHouse, a Spark
  job and the harvester stopped or killed mid-run); the one block loss
  found this way is documented with its detection and repair ([ADR-010](docs/adr/ADR-010-kafka-engine-at-least-once.md)).
- **Documented decisions.** 11 architecture decision records (ADRs), a runbook for incidents and a CI pipeline for
  Go, Python, Spark, contracts and DAGs.

## Architecture

```mermaid
flowchart LR
    SRC["OpenAlex · arXiv · INSPIRE<br/>GitHub · Zenodo · GH Archive"]

    REG[registry-go<br/>REST API] --> PG[(Postgres)]
    PG -- Debezium CDC --> K
    SRC --> HV[harvester-go]
    HV -- Avro + Schema Registry --> K{{Kafka}}
    HV -. invalid records .-> DLQ[[DLQ topics]]

    K -- Kafka engine<br/>real-time path --> CH[(ClickHouse)]
    K --> SB[Spark<br/>bronze_ingest]
    SB --> ICE[(Iceberg on MinIO<br/>bronze → silver)]
    ICE --> SG[Spark<br/>enrich, link, gold]
    SG -- batch path --> CH
    CH --> GF[Grafana<br/>dashboards and alerts]

    AF[Airflow] -. orchestrates, DQ gates,<br/>reconciliation .-> SB & SG
```

| Layer | What happens there |
| --- | --- |
| Ingestion | `harvester-go` polls OpenAlex, arXiv, INSPIRE, GitHub, Zenodo and GH Archive hourly dumps, maps them to Avro and produces to `raw.*` topics |
| Registry | `registry-go` manages tracked projects in Postgres; Debezium publishes the changes to `cdc.registry.*` |
| Real-time | ClickHouse Kafka-engine tables and materialized views build per-minute activity marts |
| Lakehouse | Spark writes Iceberg `bronze` (raw events), then `silver` with `MERGE` and cross-source paper deduplication (DOI and arXiv ID) |
| Enrichment | Spark resolves project slugs and links papers to software with tested rules and confidence scores |
| Gold | Spark computes research trends and software impact and loads them into ClickHouse |
| Orchestration | Airflow 3 DAGs run the chain, the data-quality gates, DLQ replay, backfill and Iceberg maintenance |

<details>
<summary><b>Code map</b>: the same flow at the level of modules and files</summary>

```mermaid
flowchart TB
    subgraph REG["registry-go"]
        direction LR
        R1["router.go<br/>middleware.go"] --> R2[handlers.go] --> R3[service.go] --> R4[repository.go]
    end

    subgraph HV["harvester-go"]
        MAIN["cmd/harvester/main.go"] --> SCH[scheduler.go] --> RUN[runner.go]
        RR["registry/reader.go<br/>tracked projects from cdc.registry.*"] --> RUN
        RUN --> SRC["source/<br/>openalex · arxiv · inspire<br/>github · zenodo · gharchive"]
        RUN --> PIPE["pipeline/<br/>mapper_* · validator.go"]
        RUN --> ST["state/postgres.go<br/>cursors and locks"]
        RUN --> SINK["sink.go<br/>idempotent producer"]
        MAIN --> REP["replay/replay.go<br/>replay-dlq: DLQ → raw"]
    end

    LG["loadgen-go<br/>engine.go · pacer.go"]
    R4 --> PG[(Postgres)]

    subgraph K["Kafka topics (Avro, Schema Registry)"]
        direction LR
        CDC[["cdc.registry.*"]]
        RAW[["raw.papers.* · raw.code.*"]]
        DLQ[["dlq.papers · dlq.code"]]
        SYN[["load.synthetic"]]
    end
    PG -- Debezium --> CDC
    SINK --> RAW
    SINK -. invalid .-> DLQ
    LG --> SYN

    subgraph CH["ClickHouse: platform/clickhouse"]
        Q["02_queues.sql<br/>Kafka-engine tables"] --> V["03_views.sql<br/>materialized views"]
        V --> LIVE["live_papers_1m · live_code_1m<br/>bench_events · ops_dlq_events"]
        V --> REPL["registry replica<br/>v_*_current"]
        GOLD["dm_research_trends<br/>dm_hep_software_impact"]
        OPS["ops_dq_results · ops_reconciliation<br/>ops_pipeline_runs"]
    end
    K --> Q

    subgraph SP["Spark jobs: platform/spark, run by Airflow scipulse_etl"]
        BI[bronze_ingest.py] --> BRZ[("Iceberg<br/>bronze.raw_events")]
        BRZ --> B2S["bronze_to_silver.py<br/>avro_router · paper_merge · code_silver"]
        B2S --> SLV[("Iceberg silver<br/>papers · code · links")]
        SLV --> EP["enrich_projects.py<br/>project_match · repo_names"]
        EP --> LE["link_entities.py<br/>link_rules R1–R3"]
        LE --> DQ["platform/dq/dq_run.py<br/>dq_silver · dq_gold"]
        DQ --> GT[silver_to_gold_trends.py]
        DQ --> GI[silver_to_gold_impact.py]
        BRZ --> REC[reconcile.py]
    end
    RAW --> BI
    REPL --> EP
    GT & GI --> GOLD
    DQ & REC --> OPS

    LIVE & GOLD & OPS --> GF["Grafana: platform/grafana<br/>5 dashboards · 10 alerts"]
```

</details>

## Tech stack

| Area | Technologies |
| --- | --- |
| Services | Go 1.26 (franz-go, pgx, chi), REST, Prometheus client |
| Streaming | Apache Kafka (KRaft), Confluent Schema Registry, Avro, Debezium, Kafka Connect |
| Processing | Apache Spark 3.5 (PySpark), Apache Iceberg (JDBC catalog), MinIO (S3) |
| Serving | ClickHouse 24.8 (Kafka engine, materialized views, settings profiles) |
| Orchestration and quality | Apache Airflow 3, custom data-quality framework, reconciliation jobs |
| Observability | Prometheus, Grafana 11 (dashboards, alerting) |
| Delivery | Docker Compose profiles, Make, GitHub Actions |
| Testing | Go tests with an in-memory Kafka (kfake), pytest, Spark unit tests, live integration tests, load and chaos tests |

## Results

Measured on a laptop (Windows, Docker Desktop, 12 CPU, 23.5 GB RAM).

| Measurement | Result |
| --- | --- |
| Real-time path throughput | 1,000–25,000 events/s without saturation, p95 end-to-end latency up to 0.9 s ([benchmark](docs/benchmarks/bench.md)) |
| Batch `bronze_to_silver` | 10k / 100k / 630k papers in 74 s / 823 s / 76 min in a 2 GB Spark container |
| Chaos scenarios C1–C5 | all pass the recovery criteria. The first ClickHouse stop lost about 1,000 events; 11 later runs lost none, with ClickHouse back in 69–79 s ([chaos](docs/benchmarks/chaos.md)) |
| GH Archive | 23 hourly dumps processed in 45 s with about 15 MB of harvester memory |
| Tests | 500+ pytest tests (unit, Spark and live integration) plus Go tests in four modules |

## Quick start

Requirements: Docker (Docker Desktop on Windows), about 6 GB of free memory for the core stack (more with Airflow),
and internet access for the first build.

```bash
git clone https://github.com/Su3r3n/Sci-Pulse.git && cd Sci-Pulse
cp .env.example .env        # PowerShell: copy .env.example .env
```

The full stack with Airflow needs two secrets in `.env`: `AIRFLOW_FERNET_KEY` and `AIRFLOW_JWT_SECRET`
(the commands that generate them are in `.env.example`). `scripts/check_env.py` validates them, and `make up-full`
runs it first.

```bash
make up-full    # validate .env, build the Spark image, start the core and full profiles
make seed       # register the sample projects ROOT, Rucio and XRootD
make e2e        # offline harvest from fixtures + the whole Spark chain up to gold
```

`make up` starts only the core stack (Kafka, Postgres, Debezium, MinIO, ClickHouse, harvester, Grafana).
Without `make`, run the commands from the `Makefile` recipes by hand; on Windows use `py -3` for Python.

| UI | Address |
| --- | --- |
| Grafana | <http://127.0.0.1:3000> |
| Airflow | <http://127.0.0.1:8089> (full profile) |

All ports are bound to `127.0.0.1` only. By default the harvester reads offline fixtures; set `HARVESTER_MODE=run`
in `.env` to harvest the live APIs.

### Make targets

| Target | What it does |
| --- | --- |
| `up` / `up-full` | start the core stack / core plus Airflow |
| `down` / `nuke` | stop the stack / stop it and delete all volumes |
| `seed` | create the sample projects through the registry API |
| `demo-slice` | run the Spark chain: ingest, silver, enrichment, linking, DQ, gold |
| `e2e` | offline harvest plus `demo-slice` |
| `test` | Go tests for four modules, then pytest |
| `bench`, `chaos` | load benchmark and chaos scenarios |

## Testing and CI

- `make test` runs the Go tests and pytest. Live integration tests in `tests/integration` need `INTEGRATION=1` and a
  running stack.
- [GitHub Actions](.github/workflows/ci.yml): `gofmt`, `go vet` and `go test -race` for four Go modules; the registry
  API against a real Postgres; pytest;
  Spark unit tests inside the Spark image; Avro compatibility of `contracts/*.avsc` against Schema Registry; Airflow
  DAG import. The heavy end-to-end job runs on demand (`workflow_dispatch`): it seeds the registry, checks that changes
  reach ClickHouse through Debezium, runs the whole Spark chain and requires non-empty gold marts.

## Known limitations

- The Kafka engine in ClickHouse is at-least-once: a stop can lose or duplicate one block. Reconciliation covers
  the papers mart ([ADR-010](docs/adr/ADR-010-kafka-engine-at-least-once.md)).
- MinIO uses a pinned archived image; replacing the object store is planned for the next part
  ([ADR-009](docs/adr/ADR-009-object-storage-minio.md)).
- Very large `bronze_to_silver` batches (hundreds of thousands of rows) finish, but run close to the 2 GB memory limit.
- The OpenAlex free plan allows only a publication-date cursor
  ([ADR-006](docs/adr/ADR-006-openalex-incremental-cursor.md)).
- On Windows, keep LF line endings (`.gitattributes` enforces them); CRLF breaks the shell scripts mounted into
  containers.

## Documentation

The detailed documentation is written in Russian.

| Document | Content |
| --- | --- |
| [`docs/adr/`](docs/adr) | Architecture decision records ADR-001 … ADR-010, ADR-110 |
| [`docs/contracts.md`](docs/contracts.md) | Avro contracts: topics, keys, fields and evolution rules |
| [`docs/sources.md`](docs/sources.md) | Harvester sources and their settings |
| [`docs/runbook.md`](docs/runbook.md) | Incidents: DQ failure, DLQ replay, reconciliation, backfill, chaos |
| [`docs/benchmarks/`](docs/benchmarks) | Benchmark, chaos results, link precision, methodology |
| [`docs/report.md`](docs/report.md) | Project report and demo script |

## Repository layout

```
contracts/                Avro schemas (the source of truth for every topic)
services/common-go/       shared Go library: Kafka, Avro, config, observability
services/registry-go/     project registry REST API
services/harvester-go/    harvester for six sources, DLQ replay
services/loadgen-go/      load generator for benchmarks
platform/                 Kafka, Postgres, MinIO, ClickHouse, Spark jobs, Airflow DAGs, DQ, Debezium, Prometheus, Grafana
scripts/                  benchmark, chaos, environment check, CI contract check
data/cache/               offline fixtures
docs/                     documentation
tests/                    cross-service and integration tests
```

## License

[Apache License 2.0](LICENSE)
