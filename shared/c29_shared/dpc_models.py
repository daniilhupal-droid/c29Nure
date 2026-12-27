# Generated from dpc/openapi.yaml by tools/gen-contracts.sh. Do not edit.

from __future__ import annotations

from enum import IntEnum, StrEnum
from typing import Any

from pydantic import AnyUrl, AwareDatetime, BaseModel, Field, StrictBool


class Problem(BaseModel):
    type: AnyUrl
    title: str
    status: int
    detail: str | None = None


class Metrics(BaseModel):
    queue_length: int | None = None
    queue_capacity: int | None = None
    in_flight: int | None = None
    """
    Кліки в обробці зараз
    """
    rejected: int | None = None
    """
    Відмови 429 через повну чергу
    """
    latency_ms: dict[str, Any] | None = None
    stages_ms: dict[str, Any] | None = None
    """
    p50/p95/p99 очікування в черзі, обробки й доставки результату
    """


class ClickCreate(BaseModel):
    click_id: str = Field(..., max_length=100, min_length=1, pattern='^[^\\x00]+$')
    campaign_id: str = Field(..., max_length=100, min_length=1, pattern='^[^\\x00]+$')
    cost_minor: int = Field(..., ge=1, le=1000000)


class ClickState(StrEnum):
    queued = 'queued'
    processing = 'processing'
    done = 'done'
    rejected = 'rejected'
    failed = 'failed'


class ClickRequest(BaseModel):
    id: str
    click_id: str
    campaign_id: str
    cost_minor: int
    state: ClickState
    reason: str | None = None
    accepted_at: AwareDatetime | None = None
    finished_at: AwareDatetime | None = None


class CampaignBudget(BaseModel):
    campaign_id: str
    budget_minor: int
    spent_minor: int
    charged_minor: int
    """
    Сума всіх списань (кліки Web і DPC)
    """
    charges: int
    invariant_ok: StrictBool
    """
    spent_minor == charged_minor і spent_minor <= budget_minor
    """


class EffectRequest(BaseModel):
    click_id: str
    campaign_id: str
    cost_minor: int
    fraud: StrictBool
    """
    Результат перевірки на шахрайство (повільний виклик виконавця)
    """


class Decision(StrEnum):
    charged = 'charged'
    rejected = 'rejected'


class EffectDecision(BaseModel):
    click_id: str
    decision: Decision
    reason: str | None = None
    repeated: StrictBool | None = None
    """
    true — рішення вже було збережене раніше, повторної зміни немає
    """


class Workers(IntEnum):
    integer_1 = 1
    integer_2 = 2
    integer_4 = 4


class Method(StrEnum):
    midpoint = 'midpoint'
    trapezoid = 'trapezoid'
    simpson = 'simpson'


class Mode(StrEnum):
    """
    Спільна сума: none — без синхронізації, lock — під замком, local — локальні суми
    """

    none = 'none'
    lock = 'lock'
    local = 'local'


class Order(StrEnum):
    """
    Порядок сумування всередині частини
    """

    forward = 'forward'
    pairwise = 'pairwise'


class ComputeRequest(BaseModel):
    a: float = Field(..., ge=0.0, le=1000.0)
    """
    Початок проміжку, год
    """
    b: float = Field(..., gt=0.0, le=1000.0)
    """
    Кінець проміжку, год
    """
    n: int = Field(..., ge=1, le=1000000000)
    """
    Кількість частин поділу проміжку (навантаження)
    """
    workers: Workers
    method: Method = 'midpoint'
    mode: Mode = 'local'
    """
    Спільна сума: none — без синхронізації, lock — під замком, local — локальні суми
    """
    order: Order = 'forward'
    """
    Порядок сумування всередині частини
    """
    A: float = Field(1000, gt=0.0, le=1000000000.0)
    """
    Початкова інтенсивність, кліків/год
    """
    k: float = Field(0.3, ge=0.0001, le=100.0)
    """
    Коефіцієнт втоми аудиторії, 1/год
    """
    async_: StrictBool = Field(False, alias='async')


class ComputeResult(BaseModel):
    value: float
    reference: float
    error: float
    """
    Відносна похибка |value − reference| / |reference|
    """
    wall_s: float
    pool_start_s: float | None = None
    workers: int
    n: int | None = None
    method: str | None = None
    mode: str | None = None


class State(StrEnum):
    running = 'running'
    done = 'done'
    cancelled = 'cancelled'
    failed = 'failed'


class ComputeJob(BaseModel):
    id: str
    state: State
    active_parts: int | None = None
    result: ComputeResult | None = None


class HistogramBin(BaseModel):
    from_minor: int
    to_minor: int
    count: int


class Histogram(BaseModel):
    histogram: list[HistogramBin]
    total: int
    workers: int
    wall_s: float | None = None


class State1(StrEnum):
    none = 'none'
    running = 'running'
    done = 'done'
    failed = 'failed'


class ReportJob(BaseModel):
    run: str | None = None
    state: State1
    seconds: float | None = None


class ReportRow(BaseModel):
    campaign_id: str
    site: str
    site_name: str | None = None
    category: str | None = None
    impressions: int
    clicks: int
    spend_minor: int
    ctr: float
    """
    clicks / impressions (0, якщо показів немає)
    """


class Report(BaseModel):
    job: ReportJob | None = None
    published_run: str | None = None
    rows: list[ReportRow]


class PanelWindow(BaseModel):
    campaign_id: str
    window_start: AwareDatetime
    window_end: AwareDatetime
    impressions: int
    clicks: int
    batch_id: int | None = None
    written_at: AwareDatetime | None = None


class Panel(BaseModel):
    windows: list[PanelWindow]
    events: int | None = None


class Coordinator(BaseModel):
    owner: str | None = None
    generation: int | None = None
    registered_generation: int | None = None
    lease_ttl_s: int | None = None


class GenerationRegistration(BaseModel):
    owner: str = Field(..., min_length=1, pattern='^[^\\x00]+$')
    generation: int = Field(..., ge=1, le=9223372036854775807)


class PaceWrite(BaseModel):
    campaign_id: str = Field(..., pattern='^[^\\x00]+$')
    delta: int = Field(..., ge=-1000000, le=1000000)
    """
    Зміна темпу показів, показів/год
    """
    owner: str = Field(..., min_length=1, pattern='^[^\\x00]+$')
    generation: int = Field(..., ge=1, le=9223372036854775807)


class Pace(BaseModel):
    campaign_id: str
    impressions_per_hour: int
    generation: int


class HistoryRow(BaseModel):
    id: int | None = None
    campaign_id: str | None = None
    impressions_per_hour: int | None = None
    owner: str | None = None
    generation: int | None = None
    accepted: StrictBool | None = None
    reason: str | None = None
    at: AwareDatetime | None = None


class History(BaseModel):
    writes: list[HistoryRow]
    generations: list[GenerationRegistration]


class HistoryCheck(BaseModel):
    ok: StrictBool
    accepted: int | None = None
    rejected: int | None = None
    stale_accepted: int | None = None
    """
    Прийняті записи покоління, старішого за зареєстроване на момент запису
    """
