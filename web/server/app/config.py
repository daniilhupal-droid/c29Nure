"""Settings from environment variables (compose.yaml, .env); one image runs every Web process."""

import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _on(name: str, default: str) -> bool:
    return os.environ.get(name, default) == "on"


INSTANCE = os.environ.get("INSTANCE", "local")

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://app:app@localhost:5432/app")
POOL_MIN = _int("POOL_MIN", 1)
POOL_SIZE = _int("POOL_SIZE", 10)
POOL_TIMEOUT_S = _float("POOL_TIMEOUT_S", 2.0)
STATEMENT_TIMEOUT_MS = _int("STATEMENT_TIMEOUT_MS", 5000)

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
GROUP_ID = os.environ.get("GROUP_ID", INSTANCE)
DOMAIN_TOPIC = "domain-events"
NOTIFY_TOPIC = "notifications"

EXTERNAL_URL = os.environ.get("EXTERNAL_URL", "http://localhost:8090")  # advertising network simulator
EXTERNAL_ROUTE = os.environ.get("EXTERNAL_ROUTE", "/publish")
EXTERNAL_TIMEOUT_S = _float("EXTERNAL_TIMEOUT_S", 10.0)
CLIENT_ORIGIN = os.environ.get("CLIENT_ORIGIN", "http://localhost:8081")

SESSION_TTL_H = _int("SESSION_TTL_H", 12)
TICKET_TTL_S = _int("TICKET_TTL_S", 30)
IDEMPOTENCY_TTL_H = _int("IDEMPOTENCY_TTL_H", 24)
HEARTBEAT_S = _int("HEARTBEAT_S", 20)
DRAIN_S = _float("DRAIN_S", 2.0)  # O6.3: after SIGTERM /ready answers 503 this long before the port closes

# ЛР6 (O6.1): the feature flag of the daily limit; turned on only after the backfill check
DAILY_LIMIT_ENFORCED = _on("DAILY_LIMIT_ENFORCED", "off")

PROBLEM_BASE = os.environ.get("PROBLEM_BASE", "https://c29.example/problems/")

FAULTS = _on("FAULTS", "off")
FAULT_DIR = os.environ.get("FAULT_DIR", "/faults")
