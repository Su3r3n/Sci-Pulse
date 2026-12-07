# Образ Airflow для SciPulse: Airflow + Spark (local[*]) + harvester.
# Сборка из корня репозитория (лишнее отсекает Dockerfile.dockerignore); образ spark собирается первым:
#   docker compose --profile spark build spark && docker compose --profile core --profile full build
ARG SPARK_IMAGE=scipulse/spark:3.5.3
ARG AIRFLOW_IMAGE=apache/airflow:3.0.6-python3.11

FROM ${SPARK_IMAGE} AS spark

FROM golang:1.26-alpine AS hb
WORKDIR /src
COPY services/common-go/ ./services/common-go/
COPY services/harvester-go/go.mod services/harvester-go/go.sum* ./services/harvester-go/
WORKDIR /src/services/harvester-go
RUN go mod download
WORKDIR /src
COPY services/harvester-go/ ./services/harvester-go/
WORKDIR /src/services/harvester-go
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/harvester ./cmd/harvester

FROM ${AIRFLOW_IMAGE}

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/airflow/state /opt/airflow/logs \
    && chown -R airflow:0 /opt/airflow/state /opt/airflow/logs

COPY --from=spark /opt/spark /opt/spark
COPY --from=hb /out/harvester /usr/local/bin/harvester

# py4j-0.10.9.7 идёт со Spark 3.5.x; проверка на стенде: docker run --rm scipulse/spark:3.5.3 ls /opt/spark/python/lib
ENV SPARK_HOME=/opt/spark \
    TZ=UTC \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

USER airflow
