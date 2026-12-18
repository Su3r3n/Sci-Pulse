"""Юнит-тесты разбора в scripts/ci_contracts_compat.py (без Schema Registry)."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("ci_contracts_compat", REPO_ROOT / "scripts" / "ci_contracts_compat.py")
cc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cc)


def test_parse_compat_response_compatible() -> None:
    assert cc.parse_compat_response(200, '{"is_compatible":true}') == (True, [])


def test_parse_compat_response_incompatible_with_messages() -> None:
    ok, msgs = cc.parse_compat_response(200, json.dumps({"is_compatible": False, "messages": ["READER_FIELD_MISSING_DEFAULT_VALUE: x"]}))
    assert ok is False and msgs == ["READER_FIELD_MISSING_DEFAULT_VALUE: x"]


@pytest.mark.parametrize("status,body", [
    (404, '{"error_code":40401,"message":"Subject not found"}'),
    (500, "boom"),
    (200, "not json"),
    (200, "{}"),
    (200, '{"is_compatible":"yes"}'),
    (200, "[]"),
])
def test_parse_compat_response_errors(status: int, body: str) -> None:
    with pytest.raises(cc.RegistryError):
        cc.parse_compat_response(status, body)


def test_parse_register_subjects_matches_init_script() -> None:
    pairs = cc.parse_register_subjects((REPO_ROOT / "scripts" / "init_registry.sh").read_text(encoding="utf-8"))
    assert len(pairs) == 10
    by_file = cc.subjects_by_file(pairs)
    assert set(by_file) == {p.name for p in (REPO_ROOT / "contracts").glob("*.avsc")}
    assert by_file["paper.v1.avsc"] == ["raw.papers.openalex-value", "raw.papers.arxiv-value", "raw.papers.inspire-value"]
    assert by_file["repo_snapshot.v1.avsc"] == ["raw.code.github-org.scipulse.v1.RepoSnapshot"]


def test_parse_register_subjects_ignores_other_lines() -> None:
    text = '# register_subject "a" "b"\nregister_subject() {\nregister_subject "s-value" "x.avsc"\n'
    assert cc.parse_register_subjects(text) == [("s-value", "x.avsc")]


def test_build_payload_is_schema_string() -> None:
    body = json.loads(cc.build_payload('{"type": "record",\n "name": "A", "fields": []}'))
    assert json.loads(body["schema"]) == {"type": "record", "name": "A", "fields": []}


def test_build_payload_rejects_invalid_json() -> None:
    with pytest.raises(json.JSONDecodeError):
        cc.build_payload("{oops")


def test_pick_base_ref_skips_zero_sha_and_missing() -> None:
    exists = lambda r: r in {"origin/main"}
    assert cc.pick_base_ref(["0" * 40, "", "deadbeef", "origin/main"], exists) == "origin/main"
    assert cc.pick_base_ref(["0000"], exists) is None


# --- S3-1: удаление обязательного поля краснит, nullable с default проходит (поддельный SR с правилами FULL) ---

import threading
from http.server import BaseHTTPRequestHandler, HTTPServer


def _rec(*fields: tuple[str, bool]) -> str:
    """Запись Avro; поле (имя, есть_default)."""
    fs = [{"name": n, "type": ["null", "string"] if d else "string", **({"default": None} if d else {})} for n, d in fields]
    return json.dumps({"type": "record", "name": "R", "namespace": "org.scipulse.v1", "fields": fs})


def _full_compatible(old: dict, new: dict) -> list[str]:
    o = {f["name"]: f for f in old["fields"]}
    n = {f["name"]: f for f in new["fields"]}
    msgs = [f"BACKWARD: новое поле {k} без default" for k in n if k not in o and "default" not in n[k]]
    msgs += [f"FORWARD: удалено поле {k} без default" for k in o if k not in n and "default" not in o[k]]
    return msgs


@pytest.fixture
def fake_sr():
    state = {"latest": {}, "modes": {}}

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, obj):
            b = json.dumps(obj).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)

        def _body(self):
            return json.loads(self.rfile.read(int(self.headers["Content-Length"])))

        def do_PUT(self):
            state["modes"][self.path.rsplit("/", 1)[1]] = self._body()["compatibility"]
            self._send({})

        def do_POST(self):
            body = self._body()
            if "/compatibility/subjects/" in self.path:
                subject = self.path.split("/compatibility/subjects/")[1].split("/")[0]
                msgs = _full_compatible(json.loads(state["latest"][subject]), json.loads(body["schema"]))
                self._send({"is_compatible": not msgs, "messages": msgs})
            else:
                state["latest"][self.path.split("/")[2]] = body["schema"]
                self._send({"id": 1})

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_port}", state
    srv.shutdown()


def _run(fake_sr, monkeypatch, tmp_path, base: str, current: str):
    url, state = fake_sr
    (tmp_path / "x.v1.avsc").write_text(current, encoding="utf-8")
    monkeypatch.setattr(cc, "_base_schema", lambda ref, fname: base)
    problems, skipped = cc.check(url, "BASE", tmp_path, [("x-value", "x.v1.avsc")])
    return problems, skipped, state


def test_removing_required_field_is_red(fake_sr, monkeypatch, tmp_path) -> None:
    problems, _, state = _run(fake_sr, monkeypatch, tmp_path, _rec(("a", False), ("b", False)), _rec(("a", False)))
    assert len(problems) == 1 and "FORWARD" in problems[0]
    assert state["modes"]["x-value"] == "FULL"


def test_adding_nullable_field_with_default_is_green(fake_sr, monkeypatch, tmp_path) -> None:
    problems, _, _ = _run(fake_sr, monkeypatch, tmp_path, _rec(("a", False)), _rec(("a", False), ("b", True)))
    assert problems == []


def test_adding_required_field_is_red(fake_sr, monkeypatch, tmp_path) -> None:
    problems, _, _ = _run(fake_sr, monkeypatch, tmp_path, _rec(("a", False)), _rec(("a", False), ("b", False)))
    assert len(problems) == 1 and "BACKWARD" in problems[0]


def test_compat_mode_is_full() -> None:
    assert cc.COMPAT_MODE == "FULL"
