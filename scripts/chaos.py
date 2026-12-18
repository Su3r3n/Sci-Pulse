#!/usr/bin/env python3
"""S5-4: chaos-сценарии C1-C5 под фоновой нагрузкой (ТЗ §11.2, docs/plans/wave3-s5-plan.md).

    python scripts/chaos.py [--only C1,C3] [--rate 1000] [--fault-s 60] [--recovery-timeout 600]

Сбои только через `docker compose --profile core --profile full stop|kill|start <service>` (C4/C5 - `docker kill`
одноразового контейнера, который запустил сам скрипт). down, -v, rm, volume не используются: assert_safe_docker
отклоняет такие команды. Пишет docs/benchmarks/chaos_log.csv (scenario,fault_start,fault_end,recovered_at; UTC)
и docs/benchmarks/chaos.md. Запуск из корня репозитория. Только стандартная библиотека.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
import urllib.parse
import uuid
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import benchlib as bl  # noqa: E402

SCENARIOS = ["C1", "C2", "C3", "C4", "C5"]


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Chaos-сценарии C1-C5 под фоновой нагрузкой loadgen.")
    p.add_argument("--only", default="", help="список сценариев через запятую, например C1,C3 (по умолчанию все)")
    p.add_argument("--rate", type=int, default=1000, help="фоновая нагрузка, соб/с (1000)")
    p.add_argument("--fault-s", type=int, default=60, help="длительность остановки сервиса, с (60)")
    p.add_argument("--pre-s", type=int, default=20, help="работа под нагрузкой до сбоя (замер базового p95), с (20)")
    p.add_argument("--tail-s", type=int, default=180, help="нагрузка после сбоя, с (180)")
    p.add_argument("--recovery-timeout", type=int, default=600, help="таймаут восстановления, с (600); по истечении FAIL")
    p.add_argument("--kill-after", type=int, default=25, help="C4/C5: через сколько секунд после старта убить задачу")
    p.add_argument("--c5-args", default="--once --offline", help="C5: аргументы harvester")
    p.add_argument("--loadgen-url", default=os.environ.get("LOADGEN_URL", bl.LOADGEN_URL))
    p.add_argument("--clickhouse-url", default=os.environ.get("CLICKHOUSE_URL", bl.CH_URL))
    p.add_argument("--prometheus-url", default=os.environ.get("PROMETHEUS_URL", bl.PROM_URL))
    p.add_argument("--registry-url", default=os.environ.get("REGISTRY_URL", bl.REGISTRY_URL))
    p.add_argument("--lag-group", default=os.environ.get("BENCH_LAG_GROUP", bl.LAG_GROUP))
    p.add_argument("--out-dir", default="docs/benchmarks")
    p.add_argument("--env-file", default=".env")
    return p


def select_scenarios(only: str) -> list[str]:
    if not only.strip():
        return list(SCENARIOS)
    names = [x.strip().upper() for x in only.split(",") if x.strip()]
    bad = [n for n in names if n not in SCENARIOS]
    if bad:
        raise ValueError(f"неизвестные сценарии: {bad}; допустимы {SCENARIOS}")
    return [s for s in SCENARIOS if s in names]


class Chaos:
    def __init__(self, a, env: dict[str, str]):
        self.a, self.env = a, env
        self.ch = bl.ch_from_env(a.clickhouse_url, env)
        self.lg = a.loadgen_url.rstrip("/")
        self.api_key = os.environ.get("REGISTRY_API_KEY") or env.get("REGISTRY_API_KEY", "")

    # --- наблюдение
    def sent_total(self) -> int:
        try:
            v = bl.parse_metric_text(bl.http_text(f"{self.lg}/metrics"), "loadgen_sent_total")
            if v is not None:
                return int(v)
        except Exception:
            pass
        code, body = bl.http_json("GET", f"{self.lg}/api/v1/status")
        return bl.parse_status(body)["sent"] if code == 200 else 0

    def lag(self):
        return bl.prom_instant(self.a.prometheus_url, bl.lag_expr(self.a.lag_group))

    def poll(self):
        lag = self.lag()
        n, p95 = bl.parse_recent_p95(self.ch.query(bl.recent_p95_sql(10)))
        return lag, p95

    def base_p95(self) -> float | None:
        try:
            return self.poll()[1]
        except Exception:
            return None

    def start_load(self, duration_s: int) -> None:
        q = urllib.parse.urlencode({"rate": self.a.rate, "duration": f"{duration_s}s", "profile": "steady"})
        code, body = bl.http_json("POST", f"{self.lg}/api/v1/stress-test?{q}")
        if code == 409:  # прогон уже идёт - снимаем и запускаем свой
            bl.http_json("DELETE", f"{self.lg}/api/v1/stress-test")
            time.sleep(2)
            code, body = bl.http_json("POST", f"{self.lg}/api/v1/stress-test?{q}")
        if code != 202:
            raise RuntimeError(f"не удалось запустить фоновую нагрузку: HTTP {code} {str(body)[:150]}")

    def stop_load_and_drain(self) -> None:
        bl.http_json("DELETE", f"{self.lg}/api/v1/stress-test")
        end = time.time() + 120
        while time.time() < end:
            lag = None
            try:
                lag = self.lag()
            except Exception:
                pass
            if lag is not None and lag <= 0:
                break
            time.sleep(2)
        time.sleep(5)

    # --- сбои
    def compose(self, action: str, service: str) -> None:
        r = bl.run(bl.compose_fault_cmd(action, service), timeout=180)
        if r.returncode != 0:
            raise RuntimeError(f"docker compose {action} {service}: {r.stderr.strip()[-200:]}")

    def stop_for(self, service: str) -> tuple[float, float]:
        t0 = time.time()
        self.compose("stop", service)
        time.sleep(max(0, self.a.fault_s - (time.time() - t0)))
        self.compose("start", service)
        return t0, time.time()

    def spark_stats(self) -> dict:
        cmd = bl.compose_run_cmd("spark", f"chaos-stats-{uuid.uuid4().hex[:6]}", "bash", "-c",
                                 "cat > /tmp/s.py && /opt/spark/bin/spark-submit --master local[*] /tmp/s.py",
                                 stdin=True)
        r = bl.run(cmd, timeout=600, input_text=bl.SILVER_STATS_SCRIPT)
        return bl.parse_chk_lines(r.stdout)

    def popen(self, cmd: list[str]) -> subprocess.Popen:
        bl.assert_safe_docker(cmd)
        return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                encoding="utf-8", errors="replace")

    def kill_midrun(self, cmd: list[str], name: str) -> tuple[float, float, bool, int | None]:
        """Запускает cmd, через --kill-after с убивает контейнер `name`. -> (старт, kill, убит_посреди, rc)."""
        t0 = time.time()
        proc = self.popen(cmd)
        end = time.time() + self.a.kill_after
        while time.time() < end and proc.poll() is None:
            time.sleep(0.5)
        if proc.poll() is not None:  # завершилась раньше - не «посреди»
            return t0, time.time(), False, proc.returncode
        tk = time.time()
        bl.run(bl.docker_kill_cmd(name), timeout=60)
        try:
            proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            proc.kill()
        return t0, tk, True, proc.returncode

    # --- сценарии: каждый возвращает dict(fault_start, fault_end, recovered_at, notes, pass_extra)
    def c1(self, base) -> dict:
        fs, fe = self.stop_for("kafka")
        rec = bl.wait_recovered(self.poll, base, timeout_s=self.a.recovery_timeout, lag_max=self.a.rate)
        return {"fault_start": fs, "fault_end": fe, "recovered_at": rec, "ok": rec is not None,
                "notes": ["Фактическая потеря определяется сверкой sent/rows ниже; таймаут доставки продюсера 150 с > сбоя 60 с."]}

    def c2(self, base) -> dict:
        h = {"X-API-Key": self.api_key}
        reg = self.a.registry_url.rstrip("/")
        slug = f"chaos-c2-{uuid.uuid4().hex[:8]}"
        t0 = time.time()
        self.compose("stop", "connect")
        code, proj = bl.http_json("POST", f"{reg}/api/v1/projects", {"slug": slug, "name": "chaos c2 v1", "priority": 1}, h)
        if code != 201 or not isinstance(proj, dict) or "id" not in proj:
            self.compose("start", "connect")
            raise RuntimeError(f"правка 1 (POST project) не удалась: HTTP {code}")
        pid = proj["id"]
        code2, _ = bl.http_json("PATCH", f"{reg}/api/v1/projects/{pid}", {"priority": 2}, h)
        code3, _ = bl.http_json("PATCH", f"{reg}/api/v1/projects/{pid}", {"name": "chaos c2 v3"}, h)
        time.sleep(max(0, self.a.fault_s - (time.time() - t0)))
        self.compose("start", "connect")
        fe = time.time()
        sql = (f"SELECT name, priority FROM v_projects_current WHERE id = {int(pid)} FORMAT TabSeparated")

        def visible() -> bool:
            return self.ch.query(sql).strip().split("\t") == ["chaos c2 v3", "2"]

        rec = bl.wait_recovered(self.poll, base, timeout_s=self.a.recovery_timeout, lag_max=self.a.rate, extra_check=visible)
        # The test project is the scenario's own object: remove it so it never reaches the harvester or the marts.
        code4, _ = bl.http_json("DELETE", f"{reg}/api/v1/projects/{pid}", None, h)
        notes = [f"Правки: POST (проект {pid}), PATCH priority=2, PATCH name; HTTP патчей {code2}/{code3}.",
                 f"Тестовый проект {slug} удалён после проверки: DELETE -> HTTP {code4}."]
        return {"fault_start": t0, "fault_end": fe, "recovered_at": rec,
                "ok": rec is not None and code2 == 200 and code3 == 200, "notes": notes}

    def c3(self, base) -> dict:
        fs, fe = self.stop_for("clickhouse")
        rec = bl.wait_recovered(self.poll, base, timeout_s=self.a.recovery_timeout, lag_max=self.a.rate)
        notes = []
        ok = rec is not None
        if ok:  # сверка окна сбоя (UTC), по контракту reconcile.py: --window 'S..E'
            fmt = "%Y-%m-%d %H:%M"
            s = datetime.fromtimestamp(fs - 120, tz=timezone.utc).strftime(fmt)
            e = datetime.fromtimestamp(rec + 60, tz=timezone.utc).strftime(fmt)
            r = bl.run(bl.compose_exec_cmd("airflow-scheduler", "bash", "/opt/etl/steps.sh", "reconcile",
                                           "--window", f"{s}..{e}"), timeout=1800)
            notes.append(f"reconcile --window '{s}..{e}': код {r.returncode}. Статусы loss/duplicate смотреть в ops_reconciliation "
                         "(код выхода 0 не означает «без расхождений»); duplicate лечится reconcile --repair --hour.")
            ok = r.returncode == 0
        return {"fault_start": fs, "fault_end": fe, "recovered_at": rec, "ok": ok, "notes": notes}

    def c4(self, base) -> dict:
        before = self.spark_stats()
        name = f"chaos-c4-{uuid.uuid4().hex[:6]}"
        cmd = bl.compose_run_cmd("spark", name, "bash", "/opt/etl/steps.sh", "bronze_to_silver")
        t0, tk, killed, rc = self.kill_midrun(cmd, name)
        notes = [f"bronze_to_silver убит через {tk - t0:.0f} с после старта." if killed else
                 "bronze_to_silver завершился до kill: убить посреди батча не удалось (нужен непустой новый снимок bronze)."]
        # повтор; снимок silver «после» сравнивается с эталоном «чистого» прогона: до сбоя - состояние на старте,
        # после повтора silver может вырасти на новые данные bronze, поэтому сравниваем второй повтор с первым.
        r1 = bl.run(bl.compose_run_cmd("spark", f"chaos-c4r-{uuid.uuid4().hex[:6]}", "bash", "/opt/etl/steps.sh",
                                       "bronze_to_silver"), timeout=3600)
        mid = self.spark_stats()
        r2 = bl.run(bl.compose_run_cmd("spark", f"chaos-c4s-{uuid.uuid4().hex[:6]}", "bash", "/opt/etl/steps.sh",
                                       "bronze_to_silver"), timeout=3600)
        after = self.spark_stats()
        diffs = bl.stats_equal(mid, after)
        rec = time.time() if r1.returncode == 0 and r2.returncode == 0 and killed and not diffs else None
        notes.append(f"до: {before}; после повтора: {mid}; после второго повтора: {after}.")
        notes.append("Идемпотентность: второй повтор не меняет число строк и контрольную сумму silver"
                     + ("." if not diffs else "; расхождения: " + "; ".join(diffs)))
        notes.append("Ограничение: «до» снимается без остановки bronze, поэтому строгое равенство до/после проверяется "
                     "между повтором и вторым повтором; рост silver «до -> повтор» объясняется новыми данными bronze.")
        return {"fault_start": t0, "fault_end": tk, "recovered_at": rec, "ok": rec is not None, "notes": notes}

    def c5(self, base) -> dict:
        name = f"chaos-c5-{uuid.uuid4().hex[:6]}"
        args = self.a.c5_args.split()
        cmd = bl.assert_safe_docker(bl.COMPOSE_BASE + ["run", "--rm", "--no-deps", "--name", name, "harvester", *args])
        t0, tk, killed, rc = self.kill_midrun(cmd, name)
        notes = [f"harvester убит через {tk - t0:.0f} с." if killed else "harvester завершил проход до kill (нечего убивать)."]
        r = bl.run(bl.COMPOSE_BASE + ["run", "--rm", "--no-deps", "--name", f"{name}-r", "harvester", *args], timeout=1800)
        s = bl.run(bl.compose_run_cmd("spark", f"chaos-c5s-{uuid.uuid4().hex[:6]}", "bash", "/opt/etl/steps.sh",
                                      "bronze_to_silver"), timeout=3600)
        stats = self.spark_stats()
        notes.append(f"повторный проход harvester: код {r.returncode}; bronze_to_silver: код {s.returncode}; silver: {stats}.")
        notes.append("Ограничение: автоматически проверяется завершение повтора и согласованность silver; сопоставление "
                     "ожидаемых source_id и дублей в bronze делается вручную по отчёту verify_lake.py.")
        ok = killed and r.returncode == 0 and s.returncode == 0 and bool(stats)
        return {"fault_start": t0, "fault_end": tk, "recovered_at": time.time() if ok else None, "ok": ok, "notes": notes}

    # --- драйвер
    def run_scenario(self, sid: str) -> dict:
        a = self.a
        total = a.pre_s + a.fault_s + a.tail_s
        res = {"scenario": sid, "ok": False, "sent": 0, "rows": 0, "notes": []}
        sent0 = self.sent_total()
        t_start = time.time()
        try:
            self.start_load(total)
            time.sleep(a.pre_s)
            base = self.base_p95()
            res["base_p95"] = base
            res.update(getattr(self, sid.lower())(base))
        except Exception as exc:
            res["notes"].append(f"ошибка сценария: {exc}")
            res.setdefault("fault_start", t_start)
            res.setdefault("fault_end", time.time())
            res.setdefault("recovered_at", None)
        finally:
            try:
                self.stop_load_and_drain()
            except Exception:
                pass
        res["sent"] = self.sent_total() - sent0
        try:
            res["rows"] = int(self.ch.query(bl.count_since_sql(t_start)).strip() or 0)
        except Exception as exc:
            res["notes"].append(f"rows не получены: {exc}")
        if sid in ("C1", "C3") and not bl.delivery_ok(res["sent"], res["rows"]):
            res["ok"] = False
            res["notes"].append("потери: rows < sent")
        if res.get("recovered_at") is None:
            res["ok"] = False
            res["notes"].append(f"восстановление не наступило за {a.recovery_timeout} с (или сценарий не дошёл до него)")
        return res


def render_report(results: list[dict], args) -> str:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    out = [f"# Chaos-сценарии ({now})", "",
           f"Фоновая нагрузка {args.rate} соб/с; сбой {args.fault_s} с; таймаут восстановления {args.recovery_timeout} с. "
           "`recovered_at`: lag группы `" + args.lag_group + "` не больше потока за 1 с (--rate) и p95 за последние 10 с не выше базового x1,5.", "",
           "| Сценарий | Отправлено | Сохранено | Разница | Восстановление, с | Результат |", "|---|---|---|---|---|---|"]
    for r in results:
        rec = (r["recovered_at"] - r["fault_end"]) if r.get("recovered_at") else None
        out.append(f"| {r['scenario']} | {r['sent']} | {r['rows']} | {r['rows'] - r['sent']} | "
                   f"{bl.fmt_num(rec) or 'нет'} | {'PASS' if r['ok'] else 'FAIL'} |")
    out += ["", "Разница > 0 означает дубли (допустимо для C3), < 0 - потери. C2, C4 и C5 не про sent/rows: смотрите примечания.", ""]
    for r in results:
        out += [f"## {r['scenario']}", ""] + [f"- {n}" for n in r["notes"]] + [""]
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        names = select_scenarios(args.only)
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 1
    ch = Chaos(args, bl.load_env(args.env_file))
    results, entries = [], []
    for sid in names:
        print(f"{sid} ...", flush=True)
        r = ch.run_scenario(sid)
        results.append(r)
        entries.append({k: r.get(k) for k in ("fault_start", "fault_end", "recovered_at")} | {"scenario": sid})
        print(f"  {sid}: {'PASS' if r['ok'] else 'FAIL'} sent={r['sent']} rows={r['rows']}", flush=True)
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "chaos_log.csv").write_text(bl.chaos_log_text(entries), encoding="utf-8", newline="")
    (out / "chaos.md").write_text(render_report(results, args), encoding="utf-8")
    print(f"записано: {out / 'chaos_log.csv'}, {out / 'chaos.md'}")
    return 0 if all(r["ok"] for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
