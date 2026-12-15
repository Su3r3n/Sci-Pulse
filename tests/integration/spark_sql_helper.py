"""Выполняет SQL над озером Iceberg (каталог lake) для интеграционных тестов; запускается через spark-submit.

    spark-submit spark_sql_helper.py '<json: список SQL>'

Сессия - common.get_spark (те же настройки каталога и S3A, что у джоб). Для каждого запроса печатается строка
`SQLRESULT <json: список строк-словарей>` (у DDL/DML - пустой или служебный результат). Ошибка - код 1.
"""

import json
import sys

from common import get_spark


def _plain(v):
    if hasattr(v, "asDict"):
        return {k: _plain(x) for k, x in v.asDict().items()}
    if isinstance(v, (list, tuple)):
        return [_plain(x) for x in v]
    if isinstance(v, dict):
        return {str(k): _plain(x) for k, x in v.items()}
    if isinstance(v, (bytes, bytearray)):
        return v.hex()
    if v is None or isinstance(v, (int, float, str, bool)):
        return v
    return str(v)


def main() -> int:
    stmts = json.loads(sys.argv[1])
    spark = get_spark("scipulse-it-sql")
    try:
        for sql in stmts:
            if sql.startswith("RMPATH "):  # рекурсивное удаление пути (checkpoint) через Hadoop FS
                jvm = spark.sparkContext._jvm
                path = jvm.org.apache.hadoop.fs.Path(sql[len("RMPATH "):].strip())
                fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
                print("SQLRESULT " + json.dumps([{"deleted": bool(fs.delete(path, True))}]), flush=True)
                continue
            rows = spark.sql(sql).collect()
            print("SQLRESULT " + json.dumps([_plain(r) for r in rows], ensure_ascii=False), flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"spark_sql_helper: error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
