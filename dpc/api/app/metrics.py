"""Metrics for GET /metrics (DPC O1.5).

- HTTP latency of the API (middleware);
- gauges registered by the queue: queue_length, in_flight (clicks being processed), rejected (429);
- stages of every click on the MONOTONIC clock (time.monotonic, not the wall clock that NTP may
  move): wait = start - arrival, processing = end - start, delivery = first GET that saw the
  final state - end. Percentiles over the last WINDOW clicks.
"""

import statistics
import threading
import time
from collections import Counter, deque
from collections.abc import Callable

WINDOW = 2000  # the last N latencies: percentiles follow the current load, not the whole run

_lock = threading.Lock()
_latencies_ms: deque[float] = deque(maxlen=WINDOW)
_statuses: Counter[int] = Counter()
_in_flight = 0
_gauges: dict[str, Callable[[], float | int]] = {}
_started = time.time()


_stage_times: dict[str, dict[str, float]] = {}
_stages: dict[str, deque[float]] = {name: deque(maxlen=WINDOW) for name in ("wait", "processing", "delivery")}


def _stage(request_id: str, mark: str) -> None:
    with _lock:
        times = _stage_times.setdefault(request_id, {})
        if mark in times:
            return  # only the FIRST read of the final state counts for delivery
        times[mark] = time.monotonic()
        if mark == "started" and "arrived" in times:
            _stages["wait"].append((times["started"] - times["arrived"]) * 1000)
        elif mark == "finished" and "started" in times:
            _stages["processing"].append((times["finished"] - times["started"]) * 1000)
        elif mark == "delivered" and "finished" in times:
            _stages["delivery"].append((times["delivered"] - times["finished"]) * 1000)
            del _stage_times[request_id]
        if len(_stage_times) > 50_000:  # results never read: forget the oldest
            for old in list(_stage_times)[:10_000]:
                del _stage_times[old]


def stage_arrived(request_id: str) -> None:
    _stage(request_id, "arrived")


def stage_started(request_id: str) -> None:
    _stage(request_id, "started")


def stage_finished(request_id: str) -> None:
    _stage(request_id, "finished")


def stage_delivered(request_id: str) -> None:
    _stage(request_id, "delivered")


def gauge(name: str, read: Callable[[], float | int]) -> None:
    """Register a value read at every GET /metrics, e.g. the length of your queue."""
    _gauges[name] = read


def request_started() -> None:
    global _in_flight
    with _lock:
        _in_flight += 1


def request_finished(status: int, duration_ms: float, *, count_latency: bool = True) -> None:
    global _in_flight
    with _lock:
        _in_flight -= 1
        _statuses[status] += 1
        if count_latency:
            _latencies_ms.append(duration_ms)


def _percentile(values: list[float], q: int) -> float | None:
    if not values:
        return None
    if len(values) == 1:
        return round(values[0], 1)
    return round(statistics.quantiles(values, n=100, method="inclusive")[q - 1], 1)


def snapshot() -> dict[str, object]:
    with _lock:
        values = list(_latencies_ms)
        statuses = {str(code): count for code, count in sorted(_statuses.items())}
        in_flight = _in_flight
        stages = {name: list(sample) for name, sample in _stages.items()}

    return {
        "uptime_s": round(time.time() - _started, 1),
        "latency_ms": {
            "p50": _percentile(values, 50),
            "p95": _percentile(values, 95),
            "p99": _percentile(values, 99),
        },
        "http_in_flight": in_flight,
        "responses": statuses,
        "stages_ms": {
            name: {"p50": _percentile(v, 50), "p95": _percentile(v, 95), "p99": _percentile(v, 99), "count": len(v)}
            for name, v in stages.items()
        },
        **{name: read() for name, read in _gauges.items()},
    }


def prometheus() -> str:
    """The same numbers in the Prometheus text format (GET /metrics/prom, read by Prometheus)."""
    snap = snapshot()
    lines = [f"uptime_seconds {snap['uptime_s']}", f"http_in_flight {snap['http_in_flight']}"]

    for q, value in snap["latency_ms"].items():
        if value is not None:
            lines.append(f'latency_ms{{quantile="{q}"}} {value}')
    for status, count in snap["responses"].items():
        lines.append(f'responses_total{{status="{status}"}} {count}')
    for name in _gauges:
        value = snap.get(name)
        if isinstance(value, int | float):
            lines.append(f"{name} {value}")

    return "\n".join(lines) + "\n"
