#!/usr/bin/env python3
"""S5-3: ступенчатый бенчмарк пропускной способности (docs/benchmarks/methodology.md).

    python scripts/bench.py [--steps 1000,2500,...] [--duration 60] [--warmup 10] [--docker-stats]
    python scripts/bench.py --isolation-only

Для каждой ступени: POST stress-test в loadgen, ожидание, затем из bench_events за окно ступени (без прогрева)
rows и p50/p95/p99 задержки ingested_at - produced_at, achieved из status loadgen, max lag группы ch_synthetic
из Prometheus, опционально пиковая память контейнеров (docker stats). Пишет docs/benchmarks/bench.csv и bench.md.
Запуск из корня репозитория. Только стандартная библиотека.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import benchlib as bl  # noqa: E402

DEFAULT_STEPS = [1000, 2500, 5000, 10000, 15000, 20000, 25000]
STATIC_ROOTS = ["platform/spark", "platform/etl", "platform/dq", "platform/airflow"]


def parse_steps(text: str) -> list[int]:
    try:
        steps = [int(x) for x in text.split(",") if x.strip()]
    except ValueError:
        raise argparse.ArgumentTypeError(f"--steps: ожидаются целые числа через запятую, получено {text!r}")
    if not steps or any(s <= 0 for s in steps):
        raise argparse.ArgumentTypeError("--steps: ступени должны быть положительными")
    return steps


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Ступенчатый бенчмарк loadgen -> Kafka -> ClickHouse bench_events.")
    p.add_argument("--steps", type=parse_steps, default=DEFAULT_STEPS, help="ступени, событий/с (по умолчанию 1000..25000)")
    p.add_argument("--duration", type=int, default=60, help="длительность ступени, с (60)")
    p.add_argument("--warmup", type=int, default=10, help="прогрев в начале ступени, с: не входит в окно замера (10)")
    p.add_argument("--profile", default="steady", choices=["steady", "burst"])
    p.add_argument("--drain-timeout", type=int, default=120, help="сколько ждать lag=0 после ступени, с (120)")
    p.add_argument("--pause", type=int, default=15, help="пауза между ступенями, с (15)")
    p.add_argument("--docker-stats", action="store_true", help="снимать пиковую память контейнеров через docker stats")
    p.add_argument("--isolation-only", action="store_true", help="только проверка изоляции синтетики (NFR-8)")
    p.add_argument("--skip-isolation", action="store_true")
    p.add_argument("--loadgen-url", default=os.environ.get("LOADGEN_URL", bl.LOADGEN_URL))
    p.add_argument("--clickhouse-url", default=os.environ.get("CLICKHOUSE_URL", bl.CH_URL))
    p.add_argument("--prometheus-url", default=os.environ.get("PROMETHEUS_URL", bl.PROM_URL))
    p.add_argument("--lag-group", default=os.environ.get("BENCH_LAG_GROUP", bl.LAG_GROUP))
    p.add_argument("--out-dir", default="docs/benchmarks")
    p.add_argument("--env-file", default=".env")
    p.add_argument("--note", default="", help="строка условий замера для bench.md (например, поднятые mem_limit)")
    return p


def check_isolation(ch: bl.ClickHouse) -> list[str]:
    """NFR-8: статическая проверка исходников + SQL по system.tables/columns."""
    violations = [f"упоминание load.synthetic: {h}" for h in bl.scan_static([Path(r) for r in STATIC_ROOTS])]

    def rows(key: str) -> list[list[str]]:
        text = ch.query(bl.ISOLATION_SQL[key])
        return [ln.split("\t") for ln in text.splitlines() if ln.strip()]

    dm = [r[0] for r in rows("dm_leak")]
    violations += bl.evaluate_isolation(rows("kafka"), rows("refs"), rows("columns"), dm)
    return violations


class StepRunner:
    def __init__(self, args, ch: bl.ClickHouse):
        self.a, self.ch = args, ch
        self.lg = args.loadgen_url.rstrip("/")

    def status(self) -> dict:
        code, body = bl.http_json("GET", f"{self.lg}/api/v1/status")
        if code != 200:
            raise RuntimeError(f"status HTTP {code}")
        return bl.parse_status(body)

    def lag(self):
        return bl.prom_instant(self.a.prometheus_url, bl.lag_expr(self.a.lag_group))

    def mem_mb(self) -> float:
        r = bl.run(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}"], timeout=60)
        return bl.total_mem_mb(r.stdout) if r.returncode == 0 else 0.0

    def wait_idle(self, max_s: int = 60) -> None:
        end = time.time() + max_s
        while time.time() < end and self.status()["state"] != "idle":
            time.sleep(1)

    def run_step(self, rate: int) -> dict:
        a = self.a
        self.wait_idle()
        q = urllib.parse.urlencode({"rate": rate, "duration": f"{a.duration}s", "profile": a.profile})
        t_post = time.time()
        code, body = bl.http_json("POST", f"{self.lg}/api/v1/stress-test?{q}")
        if code == 400 and "duration" in str(body):  # на случай, если loadgen ждёт секунды числом
            q = urllib.parse.urlencode({"rate": rate, "duration": a.duration, "profile": a.profile})
            t_post = time.time()
            code, body = bl.http_json("POST", f"{self.lg}/api/v1/stress-test?{q}")
        if code != 202:
            raise RuntimeError(f"POST stress-test rate={rate}: HTTP {code} {str(body)[:200]}")
        max_lag, peak_mem, max_sent, started = 0.0, 0.0, 0, None
        deadline = t_post + a.duration + 5
        while time.time() < deadline:
            st = self.status()
            started = st["started_at"] or started
            max_sent = max(max_sent, st["sent"])
            lag = self.lag()
            if lag is not None:
                max_lag = max(max_lag, lag)
            if a.docker_stats:
                peak_mem = max(peak_mem, self.mem_mb())
            if st["state"] == "idle" and time.time() > t_post + 2:
                break
            time.sleep(2)
        self.wait_idle()
        final = self.status()
        max_sent = max(max_sent, final["sent"])
        # дренаж: ждём lag=0, чтобы все события окна дошли до bench_events
        end = time.time() + a.drain_timeout
        while time.time() < end:
            lag = self.lag()
            if lag is not None:
                max_lag = max(max_lag, lag)
                if lag <= 0:
                    break
            time.sleep(2)
        time.sleep(3)  # хвост MV
        t0 = started or t_post  # часы loadgen, если отдал started_at
        win_start, win_end = t0 + a.warmup, t0 + a.duration
        n, p50, p95, p99 = bl.parse_window_row(self.ch.query(bl.window_sql(win_start, win_end)))
        achieved = bl.achieved_rate(max_sent, a.duration, final["achieved_rate"])
        return {"rate_offered": rate, "rate_achieved": achieved, "rows": n, "p50_ms": p50, "p95_ms": p95,
                "p99_ms": p99, "max_lag": max_lag, "peak_mem_mb": peak_mem if a.docker_stats else None,
                "saturated": bl.is_saturated(rate, achieved, p95), "errors": final["errors"]}


def render_report(rows: list[dict], args, isolation: list[str] | None, stopped_at: int | None) -> str:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    out = [f"# Бенчмарк пропускной способности ({now})", "",
           f"Условия: ступени по {args.duration} с, прогрев {args.warmup} с (исключён из окна), профиль {args.profile}; "
           f"Windows + Docker Desktop. Группа lag: `{args.lag_group}`. Методика: `docs/benchmarks/methodology.md`."]
    if args.note:
        out.append(f"Примечание: {args.note}")
    out += ["", "| offered, соб/с | achieved, соб/с | rows | p50, мс | p95, мс | p99, мс | max lag | пик памяти, МБ | насыщение |",
            "|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        out.append("| {} | {} | {} | {} | {} | {} | {} | {} | {} |".format(
            r["rate_offered"], bl.fmt_num(r["rate_achieved"]), r["rows"], bl.fmt_num(r["p50_ms"]) or "n/a",
            bl.fmt_num(r["p95_ms"]) or "n/a", bl.fmt_num(r["p99_ms"]) or "n/a", bl.fmt_num(r["max_lag"], 0),
            bl.fmt_num(r["peak_mem_mb"], 0) or "не снималась", "да" if r["saturated"] else "нет"))
    sat = [r["rate_offered"] for r in rows if r["saturated"]]
    out += ["", "## Насыщение", ""]
    out.append(f"Первая ступень с насыщением: {sat[0]} соб/с." if sat else "Насыщение не достигнуто на измеренных ступенях.")
    if stopped_at:
        out.append(f"Прогон остановлен после двух ступеней подряд с насыщением (последняя: {stopped_at} соб/с).")
    ok = [r for r in rows if not r["saturated"]]
    if ok:
        out.append(f"Максимальная устойчивая ступень: {ok[-1]['rate_offered']} соб/с.")
    out += ["", "Критерий: achieved < 0,9 * offered или p95 > 10 000 мс."]
    out += ["", "## Изоляция синтетики (NFR-8)", ""]
    if isolation is None:
        out.append("Не проверялась.")
    elif not isolation:
        out.append("Нарушений нет: ни gold/silver-код, ни ClickHouse-объекты, кроме `synthetic_queue`/`bench_events`, не читают `load.synthetic`; "
                   "в `dm_*` нет колонки `synthetic`.")
    else:
        out += ["Нарушения:"] + [f"- {v}" for v in isolation]
    return "\n".join(out) + "\n"


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.warmup >= args.duration:
        print("--warmup должен быть меньше --duration", file=sys.stderr)
        return 1
    env = bl.load_env(args.env_file)
    ch = bl.ch_from_env(args.clickhouse_url, env)
    isolation = None
    if not args.skip_isolation:
        try:
            isolation = check_isolation(ch)
        except Exception as exc:
            print(f"проверка изоляции не выполнена: {exc}", file=sys.stderr)
            if args.isolation_only:
                return 1
        else:
            print("изоляция:", "OK" if not isolation else f"{len(isolation)} нарушений")
            for v in isolation:
                print("  -", v)
    if args.isolation_only:
        return 0 if isolation == [] else 1

    runner = StepRunner(args, ch)
    rows: list[dict] = []
    flags: list[bool] = []
    stopped = None
    for rate in args.steps:
        print(f"ступень {rate} соб/с ...", flush=True)
        try:
            r = runner.run_step(rate)
        except Exception as exc:
            print(f"ступень {rate}: ошибка {exc}", file=sys.stderr)
            return 1
        rows.append(r)
        flags.append(r["saturated"])
        print(f"  achieved={r['rate_achieved']:.0f} rows={r['rows']} p95={bl.fmt_num(r['p95_ms'])} "
              f"max_lag={r['max_lag']:.0f} saturated={r['saturated']}", flush=True)
        if bl.should_stop(flags):
            stopped = rate
            print("два насыщения подряд: остановка")
            break
        if rate != args.steps[-1]:
            time.sleep(args.pause)

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "bench.csv").write_text(bl.bench_csv_text(rows), encoding="utf-8", newline="")
    (out / "bench.md").write_text(render_report(rows, args, isolation, stopped), encoding="utf-8")
    print(f"записано: {out / 'bench.csv'}, {out / 'bench.md'}")
    return 1 if isolation else 0


if __name__ == "__main__":
    sys.exit(main())
