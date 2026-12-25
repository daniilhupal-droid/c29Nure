"""Settings from environment variables: one image runs api, ray-head and ray-worker."""

import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


INSTANCE = os.environ.get("INSTANCE", "api")

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://app:app@localhost:5432/app")
POOL_MIN = _int("POOL_MIN", 1)
POOL_SIZE = _int("POOL_SIZE", 20)
POOL_TIMEOUT_S = _float("POOL_TIMEOUT_S", 5.0)
STATEMENT_TIMEOUT_MS = _int("STATEMENT_TIMEOUT_MS", 5000)

API_TOKEN = os.environ.get("API_TOKEN", "dev-token")
API_URL = os.environ.get("API_URL", "http://localhost:8000")  # how Ray tasks reach the effect receiver
CLIENT_ORIGIN = os.environ.get("CLIENT_ORIGIN", "http://localhost:8083")

RAY_ADDRESS = os.environ.get("RAY_ADDRESS", "local")
RUNNER_URL = os.environ.get("RUNNER_URL", "http://localhost:8070")
DATA_DIR = os.environ.get("DATA_DIR", "/data")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
EVENTS_TOPIC = os.environ.get("EVENTS_TOPIC", "impressions")
ETCD_URL = os.environ.get("ETCD_URL", "http://localhost:2379")
ROLE_KEY = os.environ.get("ROLE_KEY", "/c29/roles/pace-regulator")

# experiment modes (README, "Досліди")
QUEUE_CAPACITY = _int("QUEUE_CAPACITY", 50)
WORKERS = _int("WORKERS", 4)
RESOURCE_MODE = os.environ.get("RESOURCE_MODE", "locked")  # locked | unprotected (O1.4, test-* campaigns)
EXECUTION = os.environ.get("EXECUTION", "local")  # local (ЛР1 worker pool) | ray (ЛР3)
IN_FLIGHT_LIMIT = _int("IN_FLIGHT_LIMIT", 8)  # O3.2: Ray tasks in flight; the rest waits in the queue
FENCING = os.environ.get("FENCING", "on") == "on"  # O6.3: off = the resource does not check generations
DRAIN_TIMEOUT_S = _float("DRAIN_TIMEOUT_S", 100.0)  # Д1.4

PROBLEM_BASE = os.environ.get("PROBLEM_BASE", "https://c29.example/problems/")

FAULTS = os.environ.get("FAULTS", "off") == "on"
FAULT_DIR = os.environ.get("FAULT_DIR", "/faults")
