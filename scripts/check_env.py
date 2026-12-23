"""Проверка .env перед запуском профиля full: AIRFLOW_FERNET_KEY и AIRFLOW_JWT_SECRET не заглушки из .env.example.

Использование: python3 scripts/check_env.py [путь к .env]. Код 0: всё в порядке, 1: заглушка, пустое или невалидное значение.
"""

import base64
import sys
from pathlib import Path

PLACEHOLDER_PREFIX = "replace-with-"
GENERATE = {
    "AIRFLOW_FERNET_KEY": 'python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"',
    "AIRFLOW_JWT_SECRET": 'python3 -c "import secrets; print(secrets.token_urlsafe(48))"',
}


def read_env(path: Path) -> dict:
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        out[key.strip()] = value.strip().strip('"').strip("'")
    return out


def _valid_fernet(value: str) -> bool:
    """Один ключ или список через запятую (ротация: новый,старый); каждый элемент: 32 байта urlsafe base64."""
    parts = [p.strip() for p in value.split(",") if p.strip()]
    return bool(parts) and all(_valid_one(p) for p in parts)


def _valid_one(key: str) -> bool:
    try:
        return len(base64.urlsafe_b64decode(key.encode())) == 32
    except Exception:  # noqa: BLE001
        return False


def problems(env: dict) -> list:
    out = []
    for name, cmd in GENERATE.items():
        value = env.get(name, "")
        if not value or value.startswith(PLACEHOLDER_PREFIX):
            reason = "не задан" if not value else "остался заглушкой из .env.example"
        elif name == "AIRFLOW_FERNET_KEY" and not _valid_fernet(value):
            reason = "не похож на Fernet-ключ (нужно 32 байта в urlsafe base64)"
        else:
            continue
        out.append(f"{name} {reason}. Сгенерируйте значение и впишите в .env:\n  {cmd}")
    return out


def main(argv) -> int:
    path = Path(argv[1]) if len(argv) > 1 else Path(__file__).resolve().parents[1] / ".env"
    if not path.exists():
        print(f"{path} не найден: выполните cp .env.example .env и задайте секреты Airflow", file=sys.stderr)
        return 1
    errs = problems(read_env(path))
    for e in errs:
        print(e, file=sys.stderr)
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
