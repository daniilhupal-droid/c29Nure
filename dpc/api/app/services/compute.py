"""DPC ЛР2: clicks of a campaign with audience fatigue - the integral of c(t) = A*e^(-k*t) on [a; b].

c(t) is the click intensity (clicks/hour) t hours after the start; the integral is the number of
clicks. Reference: the antiderivative F(t) = -(A/k)*e^(-k*t), value = F(b) - F(a).

Parallel scheme (O2.1): the interval is cut into n equal cells; cells 0..n-1 are split into
`workers` contiguous ranges [n*p/w, n*(p+1)/w) - no gaps, no overlaps. Every process sums its
cells by chunks (numpy) and the parent combines the parts. Sequential part: starting the pool,
splitting, combining. Modes of the shared sum (O2.4):
  local - every process keeps a local sum and returns it (no shared state);
  lock  - every chunk is added to a shared Value under its lock;
  none  - the same shared Value without the lock: `total.value += s` is read-then-write, two
          processes read the same value and one addition is lost.
Cancellation (Д2.6): a shared Event checked between chunks; active_parts counts running parts.
"""

import math
import multiprocessing as mp
import os
import threading
import time
import uuid
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field

import numpy as np
from c29_shared.dpc_models import ComputeJob, ComputeRequest, ComputeResult

from ..jsonlog import log
from ..problems import Problem

CHUNK_LOCAL = 1_000_000  # cells per numpy call when nothing is shared
CHUNK_SHARED = 1_000  # small chunks in lock/none: many updates of the shared sum, races become visible

_total = None
_cancel = None
_active = None


def _init(total, cancel, active) -> None:  # noqa: ANN001 - multiprocessing objects
    global _total, _cancel, _active
    _total, _cancel, _active = total, cancel, active


def _warm(_: int) -> int:
    time.sleep(0.05)
    return os.getpid()


def reference(a: float, b: float, amplitude: float, k: float) -> float:
    antiderivative = lambda t: -(amplitude / k) * math.exp(-k * t)  # noqa: E731
    return antiderivative(b) - antiderivative(a)


def cells_sum(a: float, h: float, i0: int, i1: int, method: str, amplitude: float, k: float, order: str) -> float:
    x = a + np.arange(i0, i1, dtype=np.float64) * h
    c = lambda t: amplitude * np.exp(-k * t)  # noqa: E731
    if method == "midpoint":
        terms = c(x + h / 2) * h
    elif method == "trapezoid":
        terms = (c(x) + c(x + h)) * (h / 2)
    else:  # simpson on every cell
        terms = (c(x) + 4 * c(x + h / 2) + c(x + h)) * (h / 6)
    # forward = strictly left to right; pairwise = numpy's pairwise summation (smaller rounding error)
    return float(np.add.accumulate(terms)[-1]) if order == "forward" else float(terms.sum())


def part(
    a: float, h: float, start: int, end: int, method: str, amplitude: float, k: float, mode: str, order: str
) -> float | None:
    with _active.get_lock():
        _active.value += 1
    try:
        local, chunk = 0.0, CHUNK_LOCAL if mode == "local" else CHUNK_SHARED
        for i0 in range(start, end, chunk):
            if _cancel.is_set():
                return None
            s = cells_sum(a, h, i0, min(i0 + chunk, end), method, amplitude, k, order)
            if mode == "local":
                local += s
            elif mode == "lock":
                with _total.get_lock():
                    _total.value += s
            else:
                _total.value += s  # get and set are separate steps: lost updates
        return local
    finally:
        with _active.get_lock():
            _active.value -= 1


@dataclass
class Job:
    id: str
    request: ComputeRequest
    state: str = "running"
    result: ComputeResult | None = None
    ctx: mp.context.BaseContext = field(default_factory=lambda: mp.get_context("spawn"))
    done: threading.Event = field(default_factory=threading.Event)

    def __post_init__(self) -> None:
        self.cancel = self.ctx.Event()
        self.active = self.ctx.Value("i", 0)

    def model(self) -> ComputeJob:
        return ComputeJob(id=self.id, state=self.state, active_parts=self.active.value, result=self.result)


JOBS: dict[str, Job] = {}


def _text(value: object) -> str:
    return str(getattr(value, "value", value))  # an enum member or its default string


def _run(job: Job) -> None:
    r = job.request
    try:
        method, mode, order = _text(r.method), _text(r.mode), _text(r.order)
        workers, h = int(r.workers), (r.b - r.a) / r.n
        total = job.ctx.Value("d", 0.0)
        started = time.perf_counter()
        with ProcessPoolExecutor(
            max_workers=workers, mp_context=job.ctx, initializer=_init, initargs=(total, job.cancel, job.active)
        ) as pool:
            list(pool.map(_warm, range(workers)))
            pool_start = time.perf_counter() - started
            began = time.perf_counter()
            bounds = [r.n * p // workers for p in range(workers + 1)]
            futures = [
                pool.submit(part, r.a, h, bounds[p], bounds[p + 1], method, r.A, r.k, mode, order)
                for p in range(workers)
            ]
            parts = [future.result() for future in futures]
            wall = time.perf_counter() - began
        if job.cancel.is_set():
            job.state = "cancelled"
            return
        value = sum(parts) if mode == "local" else total.value
        exact = reference(r.a, r.b, r.A, r.k)
        job.result = ComputeResult(
            value=value,
            reference=exact,
            error=abs(value - exact) / abs(exact),
            wall_s=round(wall, 4),
            pool_start_s=round(pool_start, 4),
            workers=workers,
            n=r.n,
            method=method,
            mode=mode,
        )
        job.state = "done"
    except Exception as exc:  # noqa: BLE001 - the job reports failure instead of crashing the api
        log("compute.failed", job=job.id, error=type(exc).__name__, detail=str(exc)[:200])
        job.state = "failed"
    finally:
        job.done.set()


def start(request: ComputeRequest) -> Job:
    if request.b <= request.a:
        raise Problem(422, "invalid-interval", "b must be greater than a")
    job = Job(f"cj-{uuid.uuid4().hex[:12]}", request)
    JOBS[job.id] = job
    threading.Thread(target=_run, args=(job,), daemon=True).start()
    return job


def get(job_id: str) -> Job:
    job = JOBS.get(job_id)
    if job is None:
        raise Problem(404, "compute-not-found", "No such computation")
    return job


def cancel(job_id: str) -> Job:
    job = get(job_id)
    job.cancel.set()
    return job
