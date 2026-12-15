"""P5 avro_router по контракту (docs/plans/wave2-s4-spec-part1.md, раздел 2 и раздел 4 «Spark»).

    split_wire(df) -> df + magic, schema_id (int), payload
    Resolver = Callable[[int], str]; sr_resolver(base_url, timeout=10) -> Resolver (GET {base}/schemas/ids/{id} -> ["schema"], кэш)
    record_full_name(schema_json) -> str
    decode_records(df, resolver) -> dict[полное имя записи, DataFrame(поля + topic, partition, offset, kafka_ts)]

Без SR: резолвер — {id: schema_json}.__getitem__. Avro-байты делает to_avro (tests/spark/avro_wire.py).
Нужен spark-avro (SPARK_AVRO_JAR); Iceberg здесь не нужен, но общая сессия строится только с ним.
"""

import json
import threading
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

pytest.importorskip("pyspark")

from avro_wire import (  # noqa: E402
    PAPER_DDL, PAPER_V1, PAPER_V2, PAPER_V2_DDL, RELEASE, RELEASE_DDL, REPO, REPO_DDL,
    frames, paper, raw_frames, release, repo,
)
from conftest import HAS_AVRO  # noqa: E402

try:
    import avro_router  # noqa: E402
except ImportError as exc:  # до реализации тесты красные, а не пропущенные
    avro_router, _IMPORT_ERROR = None, exc


@pytest.fixture(autouse=True)
def _module_present():
    if avro_router is None:
        pytest.fail(f"platform/spark/avro_router.py is not importable: {_IMPORT_ERROR}")


PAPER = "org.scipulse.v1.Paper"
SNAP = "org.scipulse.v1.RepoSnapshot"
REL = "org.scipulse.v1.Release"

need_avro = pytest.mark.skipif(not HAS_AVRO, reason="spark-avro jar not available (set SPARK_AVRO_JAR)")


def test_record_full_name():
    assert avro_router.record_full_name(PAPER_V1) == PAPER
    assert avro_router.record_full_name(REPO) == SNAP
    assert avro_router.record_full_name(RELEASE) == REL


@need_avro
def test_split_wire_columns(spark):
    df = frames(spark, REPO, 300, REPO_DDL, [repo("o/r", 5, datetime(2026, 12, 1, 6))], "raw.code.github")
    row = avro_router.split_wire(df).collect()[0]
    magic = row["magic"]
    magic = magic[0] if isinstance(magic, (bytes, bytearray)) else magic
    assert int(magic) == 0
    assert row["schema_id"] == 300 and isinstance(row["schema_id"], int)
    assert bytes(row["payload"]) == bytes(row["value"])[5:]
    assert {"topic", "partition", "offset", "kafka_ts", "value"} <= set(row.asDict())


@need_avro
def test_two_record_types_in_one_topic_are_split(spark):
    df = frames(spark, REPO, 11, REPO_DDL, [repo("o/r", 5, datetime(2026, 12, 1, 6))], "raw.code.github").unionByName(
        frames(spark, RELEASE, 12, RELEASE_DDL,
               [release("o/r", "v1", datetime(2026, 12, 1, 6)), release("o/r", "v2", datetime(2026, 12, 1, 6))],
               "raw.code.github", first_offset=10)
    )
    out = avro_router.decode_records(df, {11: REPO, 12: RELEASE}.__getitem__)
    assert set(out) == {SNAP, REL}
    snaps = out[SNAP].collect()
    rels = out[REL].collect()
    assert len(snaps) == 1 and len(rels) == 2
    assert snaps[0]["repo_full_name"] == "o/r" and snaps[0]["stars"] == 5
    assert {r["tag"] for r in rels} == {"v1", "v2"}
    for cols in (set(out[SNAP].columns), set(out[REL].columns)):
        assert {"topic", "partition", "offset", "kafka_ts"} <= cols
    assert {r["offset"] for r in rels} == {10, 11}


@need_avro
def test_two_paper_schema_versions_both_decode(spark):
    df = frames(spark, PAPER_V1, 1, PAPER_DDL, [paper("W1", "v1 paper", doi="10.1/a")], "raw.papers.openalex").unionByName(
        frames(spark, PAPER_V2, 2, PAPER_V2_DDL, [paper("W2", "v2 paper", doi="10.1/b", extra="note")],
               "raw.papers.openalex", first_offset=5)
    )
    out = avro_router.decode_records(df, {1: PAPER_V1, 2: PAPER_V2}.__getitem__)
    assert set(out) == {PAPER}
    rows = {r["source_id"]: r for r in out[PAPER].collect()}
    assert set(rows) == {"W1", "W2"}
    assert rows["W1"]["extra_note"] is None and rows["W2"]["extra_note"] == "note"
    assert rows["W1"]["title"] == "v1 paper" and rows["W2"]["doi"] == "10.1/b"


@need_avro
def test_unknown_schema_id_raises(spark):
    df = frames(spark, REPO, 77, REPO_DDL, [repo("o/r", 5, datetime(2026, 12, 1, 6))], "raw.code.github")
    with pytest.raises(Exception):
        out = avro_router.decode_records(df, {11: REPO}.__getitem__)
        for d in out.values():
            d.count()


@need_avro
def test_bad_frames_are_skipped(spark, capsys):
    good = frames(spark, REPO, 11, REPO_DDL, [repo("o/r", 5, datetime(2026, 12, 1, 6))], "raw.code.github")
    good_bytes = bytes(good.collect()[0]["value"])
    bad = raw_frames(spark, [b"\x01" + good_bytes[1:], b"\x00\x00\x00"], "raw.code.github", first_offset=100)
    out = avro_router.decode_records(good.unionByName(bad), {11: REPO}.__getitem__)
    assert out[SNAP].count() == 1
    printed = capsys.readouterr().out
    assert "skip: bad_frame rows=2" in printed, printed


@need_avro
def test_undecodable_payload_is_dropped(spark, capsys):
    good = frames(spark, REPO, 11, REPO_DDL, [repo("o/r", 5, datetime(2026, 12, 1, 6))], "raw.code.github")
    # truncated payload: string length 8, only 2 bytes follow. NB: from_avro PERMISSIVE returns a struct of
    # nulls here (not a null struct), so the router must recognise such rows itself.
    garbage = raw_frames(spark, [b"\x00\x00\x00\x00\x0b" + b"\x10ab"], "raw.code.github", 50)
    out = avro_router.decode_records(good.unionByName(garbage), {11: REPO}.__getitem__)
    assert out[SNAP].count() == 1
    printed = capsys.readouterr().out
    assert "skip: undecodable id=11 rows=1" in printed, printed


class _SR(BaseHTTPRequestHandler):
    hits = []
    schemas = {7: REPO}

    def do_GET(self):  # noqa: N802
        _SR.hits.append(self.path)
        sid = self.path.rsplit("/", 1)[-1]
        if self.path.startswith("/schemas/ids/") and sid.isdigit() and int(sid) in _SR.schemas:
            body = json.dumps({"schema": _SR.schemas[int(sid)]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/vnd.schemaregistry.v1+json")
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()
        self.wfile.write(b'{"error_code":40403,"message":"Schema not found"}')

    def log_message(self, *args):
        pass


@pytest.fixture
def sr_url():
    _SR.hits = []
    srv = HTTPServer(("127.0.0.1", 0), _SR)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    yield f"http://127.0.0.1:{srv.server_port}"
    srv.shutdown()


def test_sr_resolver_fetches_and_caches(sr_url):
    resolve = avro_router.sr_resolver(sr_url)
    assert json.loads(resolve(7)) == json.loads(REPO)
    assert json.loads(resolve(7)) == json.loads(REPO)
    assert _SR.hits == ["/schemas/ids/7"]


def test_sr_resolver_unknown_id_raises(sr_url):
    resolve = avro_router.sr_resolver(sr_url, timeout=5)
    with pytest.raises(Exception):
        resolve(999)
