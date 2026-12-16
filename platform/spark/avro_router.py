"""Разбор Confluent-кадров bronze по schema id (P5, docs/plans/wave2-s4-spec-part1.md, раздел 2).

Значение bronze: байт 0x00, 4 байта big-endian schema id, Avro-payload. Один топик может содержать
записи разных типов и разных версий схемы: каждый id декодируется своей writer-схемой, затем строки
одной записи (по полному имени) объединяются.
"""

import json
from typing import Callable, Dict, List, Optional

import requests
from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.avro.functions import from_avro

Resolver = Callable[[int], str]


class AvroSkipRatioExceeded(RuntimeError):
    """Доля пропущенных (битых) кадров в батче выше порога SILVER_AVRO_MAX_SKIP_RATIO."""


KAFKA_COLS = ("topic", "partition", "offset", "kafka_ts")


def split_wire(df: DataFrame) -> DataFrame:
    """Добавляет magic (байт 1), schema_id (int) и payload (value без первых 5 байт)."""
    return (
        df.withColumn("magic", F.substring(F.col("value"), 1, 1))
        .withColumn("schema_id", F.conv(F.hex(F.substring(F.col("value"), 2, 4)), 16, 10).cast("int"))
        .withColumn("payload", F.substring(F.col("value"), 6, 2147483647))
    )


def sr_resolver(base_url: str, timeout: float = 10) -> Resolver:
    """id схемы -> writer-схема JSON через GET {base}/schemas/ids/{id}; ответы кэшируются."""
    base = base_url.rstrip("/")
    cache: Dict[int, str] = {}

    def resolve(schema_id: int) -> str:
        schema_id = int(schema_id)
        if schema_id not in cache:
            resp = requests.get(f"{base}/schemas/ids/{schema_id}", timeout=timeout)
            resp.raise_for_status()
            cache[schema_id] = resp.json()["schema"]
        return cache[schema_id]

    return resolve


def record_full_name(schema_json: str) -> str:
    schema = json.loads(schema_json)
    name = schema["name"]
    ns = schema.get("namespace")
    return name if "." in name or not ns else f"{ns}.{name}"


def _required_fields(schema_json: str) -> List[str]:
    """Поля верхнего уровня, которые не могут быть null (не union с null)."""
    out = []
    for field in json.loads(schema_json).get("fields", []):
        t = field["type"]
        if not (isinstance(t, list) and "null" in t) and t != "null":
            out.append(field["name"])
    return out


def decode_records(df: DataFrame, resolver: Resolver, stats: Optional[dict] = None) -> Dict[str, DataFrame]:
    """Полное имя записи -> DataFrame (поля записи + topic, partition, offset, kafka_ts).

    Плохие кадры (magic != 0 или длина < 6) и нераспознанные payload отбрасываются с сообщением в stdout.
    Если передан stats (dict), в него пишутся счётчики: total, skipped, bad_magic, too_short, undecodable.
    Ошибка резолвера пробрасывается: батч падает, watermark не двигается.
    """
    counters = {"total": 0, "skipped": 0, "bad_magic": 0, "too_short": 0, "undecodable": 0}
    if stats is not None:
        stats.update(counters)
        counters = stats
    wired = split_wire(df)
    counters["total"] = wired.count()
    frame_ok = (F.hex(F.col("magic")) == "00") & (F.length(F.col("value")) >= 6)
    too_short = wired.filter(F.length(F.col("value")) < 6).count()
    bad = wired.filter(~frame_ok).count()
    counters["too_short"] = too_short
    counters["bad_magic"] = bad - too_short
    counters["skipped"] += bad
    if bad:
        print(f"skip: bad_frame rows={bad}")
    good = wired.filter(frame_ok)

    ids = sorted(r["schema_id"] for r in good.select("schema_id").distinct().collect())
    by_name: Dict[str, List[DataFrame]] = {}
    for sid in ids:
        schema_json = resolver(sid)
        name = record_full_name(schema_json)
        decoded = good.filter(F.col("schema_id") == sid).withColumn(
            "_p", from_avro(F.col("payload"), schema_json, {"mode": "PERMISSIVE"})
        )
        # PERMISSIVE при битом payload отдаёт struct из null, а не null: распознаём по обязательным полям.
        required = _required_fields(schema_json)
        if required:
            ok = F.lit(True)
            for field in required:
                ok = ok & F.col("_p")[field].isNotNull()
        else:
            ok = F.col("_p").isNotNull()
        # S6-B: DISK_ONLY, not cache(): with MEMORY_AND_DISK a 630k-row batch overflowed the 2g driver heap when Spark
        # pulled spilled blocks back into memory (BlockManager.maybeCacheDiskValuesInMemory).
        decoded = decoded.persist(StorageLevel.DISK_ONLY)
        undecodable = decoded.filter(~ok).count()
        counters["undecodable"] += undecodable
        counters["skipped"] += undecodable
        if undecodable:
            print(f"skip: undecodable id={sid} rows={undecodable}")
        part = decoded.filter(ok).select("_p.*", *KAFKA_COLS)
        by_name.setdefault(name, []).append(part)

    out: Dict[str, DataFrame] = {}
    for name, parts in by_name.items():
        merged = parts[0]
        for p in parts[1:]:
            merged = merged.unionByName(p, allowMissingColumns=True)
        out[name] = merged
    return out
