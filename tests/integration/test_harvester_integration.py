"""Интеграционные проверки harvester на живом стенде (docker compose --profile core: postgres, kafka, schema-registry).

Запуск: INTEGRATION=1 python -m pytest tests/integration -q. Без INTEGRATION=1 — skip (conftest); без
127.0.0.1:9094 / :8081 / :5432 или без Go — skip модуля.

Harvester собирается бинарником на хосте (GOWORK=off go build ./cmd/harvester) и запускается с env стенда.
Контракт CLI: docs/plans/wave2-plan.md §2, services/harvester-go/cmd/harvester/main.go.

Сценарии:
1. Офлайн-сбор из data/cache/<src>: приращение raw.* и dlq.* по фикстурам, Avro через Schema Registry
   (magic byte проверяет KafkaAvroDeserializer, schema id -> subject по теме; raw.code.github — TopicRecordNameStrategy),
   причины DLQ, ключи сообщений.
2. /metrics (harvester_valid_total, harvester_dlq_total с меткой source) и /healthz во время прогона.
3. Лок по источнику: pg_advisory_lock(hashtext('harvester:'||source)) удерживается из psql в контейнере postgres.
4. replay-dlq: --dry-run, реальный запуск (drop_bad_doi), повтор, другой --since.
5. Коды выхода: неизвестный источник, недоступный Kafka, --until при --offline.

Допущения:
- В темах уже есть сообщения прошлых прогонов: везде считается приращение смещений (до/после).
- Прогон по одному источнику последовательный: тесты модуля не параллелятся (xdist не используется).
- «Держать прогон живым» для /metrics: удерживаем лок arxiv, прогон inspire,arxiv ждёт arxiv, inspire уже посчитан.
- replay: --since = начало текущей секунды UTC после паузы, поэтому старые конверты (failed_at < since) не совпадают,
  группа harvester-replay-dlq-bad_doi-<since> новая на каждый прогон тестов. Проверка «другой --since читает с начала»
  делается в --dry-run, чтобы не плодить дубли в raw.*.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import subprocess
import time
import urllib.request
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
HARVESTER_SRC = ROOT / "services" / "harvester-go"
CACHE_DIR = ROOT / "data" / "cache"

KAFKA_CT = os.environ.get("KAFKA_IT_CONTAINER", "scipulse-kafka-1")
SR_CT = os.environ.get("SR_IT_CONTAINER", "scipulse-schema-registry-1")
PG_CT = os.environ.get("PG_IT_CONTAINER", "scipulse-postgres-1")
SR_URL = "http://127.0.0.1:8081"
PG_DSN = "postgres://harvester_app:harvester_dev_pass@127.0.0.1:5432/harvester?sslmode=disable"

PAPER_REASONS = {"missing_title", "bad_doi", "no_authors", "future_published_at", "missing_published_at", "parse_error"}
CODE_REASONS = {"http_404", "parse_error", "missing_published_at", "missing_source_id", "missing_title"}

# Ожидания по фикстурам data/cache/<src>/0*_* (docs/plans/wave2-s3-round3-spec.md, wave2-s4-spec-part1.md T1).
EXPECT = {
    "openalex": {"raw": ("raw.papers.openalex", 3), "dlq": ("dlq.papers", 6), "reasons": PAPER_REASONS},
    "arxiv": {"raw": ("raw.papers.arxiv", 2), "dlq": ("dlq.papers", 5),
              "reasons": PAPER_REASONS - {"missing_published_at"}},
    "inspire": {"raw": ("raw.papers.inspire", 3), "dlq": ("dlq.papers", 6), "reasons": PAPER_REASONS},
    "github": {"raw": ("raw.code.github", 3), "dlq": ("dlq.code", 3),
               "reasons": {"http_404", "parse_error", "missing_published_at"}},
    "zenodo": {"raw": ("raw.code.zenodo", 3), "dlq": ("dlq.code", 3),
               "reasons": {"missing_source_id", "missing_title", "parse_error"}},
}
ALL_TOPICS = sorted({t for e in EXPECT.values() for t in (e["raw"][0], e["dlq"][0])})

_NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=2):
            return True
    except OSError:
        return False


if os.environ.get("INTEGRATION") == "1":
    _down = [p for p in (9094, 8081, 5432) if not _port_open(p)]
    if _down:
        pytestmark = [pytestmark, pytest.mark.skip(reason=f"стенд недоступен: порты {_down} закрыты")]
    elif shutil.which("go") is None or shutil.which("docker") is None:
        pytestmark = [pytestmark, pytest.mark.skip(reason="нужны go и docker на хосте")]


# --------------------------------------------------------------------------------------------- helpers


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _docker(*args: str, timeout: int = 60) -> str:
    res = subprocess.run(["docker", "exec", *args], capture_output=True, text=True, timeout=timeout)
    if res.returncode != 0:
        raise RuntimeError(f"docker exec {args[:2]} rc={res.returncode}: {res.stderr[-500:]}")
    return res.stdout


def offsets(topic: str) -> dict[int, int]:
    out = _docker(KAFKA_CT, "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092",
                  "--topic", topic)
    res = {}
    for line in out.splitlines():
        t, p, o = line.strip().rsplit(":", 2)
        if t == topic:
            res[int(p)] = int(o)
    return res


def snapshot(topics=ALL_TOPICS) -> dict[str, dict[int, int]]:
    return {t: offsets(t) for t in topics}


def delta(before: dict, after: dict, topic: str) -> int:
    return sum(after[topic].get(p, 0) - before[topic].get(p, 0) for p in after[topic])


def consume(topic: str, before: dict[int, int], after: dict[int, int]) -> list[dict]:
    """Читает сообщения [before, after) по каждой партиции через kafka-avro-console-consumer.

    Десериализатор Confluent отвергает сообщение без magic byte 0 / с неизвестным schema id, так что
    успешное декодирование — это проверка wire-формата. Возвращает {key, value, schema_id}.
    """
    recs = []
    for part, end in sorted(after.items()):
        start = before.get(part, 0)
        if end <= start:
            continue
        out = _docker(
            SR_CT, "kafka-avro-console-consumer", "--bootstrap-server", "kafka:9092", "--topic", topic,
            "--partition", str(part), "--offset", str(start), "--max-messages", str(end - start),
            "--timeout-ms", "15000", "--property", "schema.registry.url=http://localhost:8081",
            "--property", "print.key=true", "--property", "print.schema.ids=true",
            "--property", "key.deserializer=org.apache.kafka.common.serialization.StringDeserializer",
            timeout=90,
        )
        got = []
        for line in out.splitlines():
            parts = line.split("\t")
            if len(parts) == 3 and parts[1].startswith("{") and parts[2].strip().isdigit():
                key = None if parts[0] == "null" else parts[0]
                got.append({"key": key, "value": json.loads(parts[1]), "schema_id": int(parts[2])})
        assert len(got) == end - start, f"{topic}/{part}: декодировано {len(got)} из {end - start}"
        recs.extend(got)
    return recs


_SUBJECTS: dict[int, set[str]] = {}


def subjects(schema_id: int) -> set[str]:
    if schema_id not in _SUBJECTS:
        with _NO_PROXY.open(f"{SR_URL}/schemas/ids/{schema_id}/versions", timeout=10) as r:
            _SUBJECTS[schema_id] = {v["subject"] for v in json.load(r)}
    return _SUBJECTS[schema_id]


def _opt(v):
    """Avro union в JSON-выводе консьюмера: {"string": x} -> x."""
    if isinstance(v, dict) and len(v) == 1:
        return next(iter(v.values()))
    return v


@pytest.fixture(scope="module")
def harvester_bin(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("harvester") / "harvester"
    env = dict(os.environ, GOWORK="off")
    res = subprocess.run(["go", "build", "-o", str(out), "./cmd/harvester"], cwd=HARVESTER_SRC, env=env,
                         capture_output=True, text=True, timeout=600)
    assert res.returncode == 0, res.stderr[-2000:]
    return out


def _env(**over) -> dict:
    env = dict(os.environ)
    env.update(
        HARVESTER_DB_DSN=PG_DSN, KAFKA_BROKERS="127.0.0.1:9094", SCHEMA_REGISTRY_URL=SR_URL,
        HARVESTER_CACHE_DIR=str(CACHE_DIR), HARVESTER_METRICS_ADDR=f"127.0.0.1:{_free_port()}",
    )
    env.update(over)
    return env


def run_h(binary: Path, *args: str, timeout: int = 120, **env_over) -> subprocess.CompletedProcess:
    return subprocess.run([str(binary), *args], env=_env(**env_over), capture_output=True, text=True,
                          timeout=timeout, cwd=ROOT)


def start_h(binary: Path, *args: str, **env_over) -> tuple[subprocess.Popen, str]:
    env = _env(**env_over)
    p = subprocess.Popen([str(binary), *args], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                         text=True, cwd=ROOT)
    return p, env["HARVESTER_METRICS_ADDR"]


@contextmanager
def hold_lock(source: str):
    """Держит pg_advisory_lock(hashtext('harvester:'||source)) в отдельной сессии psql; закрытие stdin снимает."""
    p = subprocess.Popen(
        ["docker", "exec", "-i", "-e", "PGPASSWORD=harvester_dev_pass", PG_CT, "psql", "-h", "127.0.0.1",
         "-U", "harvester_app", "-d", "harvester", "-qtA", "-v", "ON_ERROR_STOP=1"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        p.stdin.write(f"SELECT pg_advisory_lock(hashtext('harvester:{source}'));\n\\echo LOCKED\n")
        p.stdin.flush()
        deadline = time.time() + 20
        while time.time() < deadline:
            line = p.stdout.readline()
            if line.strip() == "LOCKED":
                break
            if not line and p.poll() is not None:
                raise RuntimeError(f"psql завершился: {p.stderr.read()[-500:]}")
        else:
            raise RuntimeError("не дождались лока в psql")
        yield p
    finally:
        if p.stdin and not p.stdin.closed:
            p.stdin.close()
        try:
            p.wait(timeout=20)
        except subprocess.TimeoutExpired:
            p.kill()


def _release(holder: subprocess.Popen) -> None:
    holder.stdin.close()
    holder.wait(timeout=20)


def _http(url: str) -> tuple[int, str]:
    with _NO_PROXY.open(url, timeout=5) as r:
        return r.status, r.read().decode()


# --------------------------------------------------------------------------------------------- 1. офлайн-сбор


def _check_papers(src: str, raw: list[dict], dlq: list[dict]) -> None:
    topic = EXPECT[src]["raw"][0]
    for r in raw:
        assert f"{topic}-value" in subjects(r["schema_id"]), r
        v = r["value"]
        assert v["source"] == src
        doi = _opt(v["doi"])
        assert r["key"] == (doi if doi else f"{src}:{v['source_id']}"), r
    reasons = Counter(_opt(d["value"]["reason"]) for d in dlq)
    for d in dlq:
        assert "dlq.papers-value" in subjects(d["schema_id"])
        assert d["value"]["source"] == src and d["value"]["original_topic"] == topic
        assert d["value"]["attempt"] == 0
    assert set(reasons) <= PAPER_REASONS, reasons
    assert set(reasons) == EXPECT[src]["reasons"], reasons


@pytest.mark.parametrize("sources", [None, "github,zenodo"], ids=["papers_default", "github_zenodo"])
def test_offline_harvest_by_fixtures(harvester_bin, sources):
    names = ["openalex", "arxiv", "inspire"] if sources is None else sources.split(",")
    before = snapshot()
    args = ["run", "--once", "--offline", "--lock-wait", "30s"] + ([] if sources is None else ["--sources", sources])
    res = run_h(harvester_bin, *args)
    assert res.returncode == 0, res.stderr[-1500:]
    after = snapshot()

    exp: Counter = Counter()
    for n in names:
        exp[EXPECT[n]["raw"][0]] += EXPECT[n]["raw"][1]
        exp[EXPECT[n]["dlq"][0]] += EXPECT[n]["dlq"][1]
    got = {t: delta(before, after, t) for t in ALL_TOPICS}
    assert got == {t: exp.get(t, 0) for t in ALL_TOPICS}

    dlq_topic = "dlq.papers" if sources is None else "dlq.code"
    dlq_all = consume(dlq_topic, before[dlq_topic], after[dlq_topic])
    for n in names:
        raw = consume(EXPECT[n]["raw"][0], before[EXPECT[n]["raw"][0]], after[EXPECT[n]["raw"][0]])
        dlq = [d for d in dlq_all if d["value"]["source"] == n]
        assert len(dlq) == EXPECT[n]["dlq"][1], (n, [d["value"]["reason"] for d in dlq])
        if n in ("openalex", "arxiv", "inspire"):
            _check_papers(n, raw, dlq)
            if n == "inspire":
                assert "inspire:2790002" in {r["key"] for r in raw}  # без DOI -> inspire:<control_number>
        elif n == "github":
            kinds = Counter()
            for r in raw:
                subs = subjects(r["schema_id"])
                assert subs & {"raw.code.github-org.scipulse.v1.RepoSnapshot", "raw.code.github-org.scipulse.v1.Release"}, subs
                kinds["Release" if any(s.endswith(".Release") for s in subs) else "RepoSnapshot"] += 1
                assert r["key"] == "scikit-hep/awkward" == r["value"]["repo_full_name"]
            assert kinds == {"RepoSnapshot": 1, "Release": 2}
            by_reason = {d["value"]["reason"]: d for d in dlq}
            assert set(by_reason) == EXPECT["github"]["reasons"]
            assert by_reason["http_404"]["value"]["stage"] == "fetch"
            assert by_reason["http_404"]["value"]["original_topic"] == "raw.code.github"
        else:  # zenodo
            for r in raw:
                assert "raw.code.zenodo-value" in subjects(r["schema_id"])
                assert r["key"] == r["value"]["record_doi"]
            assert {r["key"] for r in raw} == {"10.5281/zenodo.14123456", "10.5281/zenodo.13900001",
                                                "10.5281/zenodo.13500010"}
            assert {d["value"]["reason"] for d in dlq} == EXPECT["zenodo"]["reasons"]
        for d in dlq:
            assert d["value"]["reason"] in CODE_REASONS | PAPER_REASONS
            if n in ("github", "zenodo"):
                assert "dlq.code-value" in subjects(d["schema_id"])
                assert d["value"]["original_topic"] == EXPECT[n]["raw"][0]


# --------------------------------------------------------------------------------------------- 2. метрики


def test_metrics_and_healthz_during_run(harvester_bin):
    with hold_lock("arxiv") as holder:
        proc, addr = start_h(harvester_bin, "run", "--once", "--offline", "--sources", "inspire,arxiv",
                             "--lock-wait", "40s")
        try:
            metrics = ""
            deadline = time.time() + 20
            while time.time() < deadline:
                try:
                    _, metrics = _http(f"http://{addr}/metrics")
                    if 'harvester_valid_total{source="inspire"}' in metrics:
                        break
                except OSError:
                    pass
                time.sleep(0.3)
            assert proc.poll() is None, "прогон должен ждать лок arxiv"
            status, health = _http(f"http://{addr}/healthz")
        finally:
            _release(holder)
            out, _ = proc.communicate(timeout=60)
    assert proc.returncode == 0, out[-1500:]
    assert status == 200 and json.loads(health).get("status") == "ok", health
    assert re.search(r'^harvester_valid_total\{source="inspire"\} 3(\.0)?$', metrics, re.M), metrics[-2000:]
    dlq = {m.group(1): float(m.group(2)) for m in
           re.finditer(r'^harvester_dlq_total\{reason="([a-z_0-9]+)",source="inspire"\} (\S+)$', metrics, re.M)}
    assert set(dlq) == PAPER_REASONS and sum(dlq.values()) == 6, dlq


# --------------------------------------------------------------------------------------------- 3. лок


def test_lock_not_acquired_exits_1(harvester_bin):
    topics = ["raw.papers.inspire", "dlq.papers"]
    before = snapshot(topics)
    with hold_lock("inspire"):
        t0 = time.time()
        res = run_h(harvester_bin, "run", "--once", "--offline", "--sources", "inspire", "--lock-wait", "1s",
                    timeout=60)
        elapsed = time.time() - t0
    after = snapshot(topics)
    assert res.returncode == 1, (res.returncode, res.stderr[-1000:])
    assert "lock" in res.stderr.lower(), res.stderr[-1000:]
    assert elapsed < 15, elapsed
    assert all(delta(before, after, t) == 0 for t in topics)


def test_two_processes_same_source_wait_then_each_one_batch(harvester_bin):
    """Оба процесса стартуют под чужим локом, ждут (ничего не пишут), после снятия — по одной полной пачке."""
    topics = ["raw.papers.inspire", "dlq.papers"]
    before = snapshot(topics)
    with hold_lock("inspire") as holder:
        a, _ = start_h(harvester_bin, "run", "--once", "--offline", "--sources", "inspire", "--lock-wait", "40s")
        b, _ = start_h(harvester_bin, "run", "--once", "--offline", "--sources", "inspire", "--lock-wait", "40s")
        try:
            time.sleep(3)
            assert a.poll() is None and b.poll() is None, "оба должны ждать лок"
            mid = snapshot(topics)
            assert all(delta(before, mid, t) == 0 for t in topics), "под чужим локом ничего не публикуется"
        finally:
            _release(holder)
            out_a, _ = a.communicate(timeout=60)
            out_b, _ = b.communicate(timeout=60)
    assert a.returncode == 0, out_a[-1000:]
    assert b.returncode == 0, out_b[-1000:]
    after = snapshot(topics)
    assert delta(before, after, "raw.papers.inspire") == 2 * 3
    assert delta(before, after, "dlq.papers") == 2 * 6
    keys = Counter(r["key"] for r in consume("raw.papers.inspire", before["raw.papers.inspire"],
                                              after["raw.papers.inspire"]))
    assert set(keys.values()) == {2} and len(keys) == 3, keys


# --------------------------------------------------------------------------------------------- 4. replay-dlq


def _group_offsets(group: str) -> dict[int, int]:
    res = subprocess.run(
        ["docker", "exec", KAFKA_CT, "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server",
         "localhost:9092", "--describe", "--group", group], capture_output=True, text=True, timeout=60)
    out = {}
    for line in res.stdout.splitlines():
        cols = line.split()
        if len(cols) >= 4 and cols[0] == group and cols[1] == "dlq.papers" and cols[3].isdigit():
            out[int(cols[2])] = int(cols[3])
    return out


def _stats(stdout: str) -> dict[str, int]:
    m = re.search(r"scanned=(\d+) matched=(\d+) published=(\d+) requeued=(\d+)", stdout)
    assert m, stdout
    return dict(zip(("scanned", "matched", "published", "requeued"), map(int, m.groups())))


def test_replay_dlq_bad_doi(harvester_bin):
    raw_topics = ["raw.papers.openalex", "raw.papers.arxiv", "raw.papers.inspire"]
    topics = raw_topics + ["dlq.papers"]
    time.sleep(1.1)
    since_dt = datetime.now(timezone.utc).replace(microsecond=0)
    since = since_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    group = "harvester-replay-dlq-bad_doi-" + since_dt.strftime("%Y%m%d%H%M%S")
    time.sleep(0.05)

    # Свежая порция DLQ: по одному bad_doi из openalex, arxiv, inspire.
    res = run_h(harvester_bin, "run", "--once", "--offline", "--lock-wait", "30s")
    assert res.returncode == 0, res.stderr[-1000:]

    # dry-run: ничего не публикует и не коммитит.
    s0 = snapshot(topics)
    res = run_h(harvester_bin, "replay-dlq", "--reason", "bad_doi", "--since", since, "--dry-run")
    assert res.returncode == 0, res.stderr[-1000:]
    dry = _stats(res.stdout)
    assert dry["matched"] == 3 and dry["published"] + dry["requeued"] == 3, dry
    assert snapshot(topics) == s0
    assert _group_offsets(group) == {}

    # Реальный запуск.
    res = run_h(harvester_bin, "replay-dlq", "--reason", "bad_doi", "--since", since)
    assert res.returncode == 0, res.stderr[-1000:]
    real = _stats(res.stdout)
    assert (real["matched"], real["published"], real["requeued"]) == (dry["matched"], dry["published"], dry["requeued"])
    s1 = snapshot(topics)
    assert sum(delta(s0, s1, t) for t in raw_topics) == real["published"]
    assert delta(s0, s1, "dlq.papers") == real["requeued"]
    assert _group_offsets(group) == s0["dlq.papers"], "группа закоммичена до конца DLQ на старте"
    published = [r for t in raw_topics for r in consume(t, s0[t], s1[t])]
    for r in published:
        assert _opt(r["value"]["doi"]) is None, r  # drop_bad_doi
        assert r["key"], r
    requeued = consume("dlq.papers", s0["dlq.papers"], s1["dlq.papers"])
    for d in requeued:
        assert d["value"]["attempt"] == 1 and _opt(d["value"]["rule_applied"]) in (None, "drop_bad_doi"), d

    # Повторный запуск с теми же --reason/--since: ничего не публикует.
    res = run_h(harvester_bin, "replay-dlq", "--reason", "bad_doi", "--since", since)
    assert res.returncode == 0, res.stderr[-1000:]
    again = _stats(res.stdout)
    s2 = snapshot(topics)
    assert again["published"] == 0, again
    assert all(delta(s1, s2, t) == 0 for t in raw_topics)
    assert again["requeued"] == 0 and delta(s1, s2, "dlq.papers") == 0, again

    # Другой --since -> другая группа -> чтение DLQ с начала (dry-run, без побочных эффектов).
    since2 = (since_dt - timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    res = run_h(harvester_bin, "replay-dlq", "--reason", "bad_doi", "--since", since2, "--dry-run")
    assert res.returncode == 0, res.stderr[-1000:]
    other = _stats(res.stdout)
    assert other["scanned"] == sum(s2["dlq.papers"].values()), other


# --------------------------------------------------------------------------------------------- 5. ошибки


def test_unknown_source_exits_1(harvester_bin):
    before = snapshot()
    res = run_h(harvester_bin, "run", "--once", "--offline", "--sources", "inspire,nope", timeout=30)
    assert res.returncode == 1
    assert 'unknown source "nope"' in res.stderr
    assert snapshot() == before


def test_unknown_replay_reason_exits_1(harvester_bin):
    res = run_h(harvester_bin, "replay-dlq", "--reason", "nope", "--since", "2026-01-01T00:00:00Z", timeout=30)
    assert res.returncode == 1 and "nope" in res.stderr


def test_kafka_unreachable_exits_1(harvester_bin):
    topics = ["raw.papers.inspire", "dlq.papers"]
    before = snapshot(topics)
    res = run_h(harvester_bin, "run", "--once", "--offline", "--sources", "inspire", "--lock-wait", "5s",
                timeout=90, KAFKA_BROKERS="127.0.0.1:1", KAFKA_DELIVERY_TIMEOUT="5s")
    assert res.returncode == 1, res.stderr[-1000:]
    assert "kafka" in res.stderr.lower()
    res2 = run_h(harvester_bin, "replay-dlq", "--reason", "bad_doi", "--since", "2026-01-01T00:00:00Z",
                 "--dry-run", timeout=90, KAFKA_BROKERS="127.0.0.1:1")
    assert res2.returncode == 1, res2.stdout + res2.stderr[-1000:]
    assert snapshot(topics) == before


@pytest.mark.parametrize("until", ["2000-01-01T00:00:00Z", "not-a-time"])
def test_until_ignored_offline(harvester_bin, until):
    topics = ["raw.papers.inspire", "dlq.papers"]
    before = snapshot(topics)
    res = run_h(harvester_bin, "run", "--once", "--offline", "--sources", "inspire", "--until", until,
                "--lock-wait", "30s")
    assert res.returncode == 0, res.stderr[-1000:]
    after = snapshot(topics)
    assert (delta(before, after, "raw.papers.inspire"), delta(before, after, "dlq.papers")) == (3, 6)


def test_until_invalid_online_exits_1(harvester_bin):
    """Контроль к предыдущему: без --offline битый --until — ошибка до любой работы."""
    res = run_h(harvester_bin, "run", "--once", "--sources", "inspire", "--until", "not-a-time", timeout=30)
    assert res.returncode == 1
