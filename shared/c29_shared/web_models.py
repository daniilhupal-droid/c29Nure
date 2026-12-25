# Generated from web/openapi.yaml by tools/gen-contracts.sh. Do not edit.

from __future__ import annotations

from enum import StrEnum
from typing import Any

from pydantic import AnyUrl, AwareDatetime, BaseModel, ConfigDict, Field, SecretStr


class Health(BaseModel):
    status: str | None = None
    instance: str | None = None


class Problem(BaseModel):
    type: AnyUrl
    title: str
    status: int
    detail: str | None = None
    instance: str | None = None


class LoginRequest(BaseModel):
    login: str = Field(..., max_length=100, min_length=1)
    password: SecretStr = Field(..., max_length=200, min_length=1)


class LoginResponse(BaseModel):
    access_token: str
    token_type: str = Field(..., examples=['Bearer'])
    expires_at: AwareDatetime


class Role(StrEnum):
    user = 'user'
    staff = 'staff'


class CampaignStatus(StrEnum):
    draft = 'draft'
    active = 'active'
    paused = 'paused'
    finished = 'finished'
    cancelled = 'cancelled'


class Campaign(BaseModel):
    id: str
    user_id: str
    title: str
    budget_minor: int
    """
    Загальний бюджет, копійки
    """
    spent_minor: int
    """
    Уже списано, копійки (завжди не більше бюджету)
    """
    cpc_minor: int
    """
    Ціна одного кліку, копійки
    """
    daily_limit_minor: int | None = None
    """
    Денний ліміт витрат за датою в зоні рекламодавця (ЛР6); null — лише загальний бюджет
    """
    currency: str = Field(..., examples=['UAH'])
    status: CampaignStatus
    version: int
    created_at: AwareDatetime


class CampaignCreate(BaseModel):
    model_config = ConfigDict(
        extra='forbid',
    )
    title: str = Field(..., max_length=200, min_length=1)
    budget_minor: int = Field(..., ge=0, le=100000000000)
    cpc_minor: int = Field(..., ge=1, le=1000000)
    daily_limit_minor: int | None = Field(None, ge=1)


class CampaignUpdate(BaseModel):
    """
    Лише ці поля. Поля власника, стану, версії, бюджету й витрат дають 422
    """

    model_config = ConfigDict(
        extra='forbid',
    )
    title: str | None = Field(None, max_length=200, min_length=1)
    cpc_minor: int | None = Field(None, ge=1, le=1000000)
    daily_limit_minor: int | None = Field(None, ge=1)


class CampaignPage(BaseModel):
    items: list[Campaign]
    next_cursor: str | None
    """
    null — це остання сторінка
    """


class ChargeCreate(BaseModel):
    click_id: str = Field(..., max_length=100, min_length=1)
    """
    Ідентифікатор кліку, спільний для Web і DPC
    """
    campaign_id: str = Field(..., max_length=100, min_length=1)


class Channel(StrEnum):
    web = 'web'
    dpc = 'dpc'


class Charge(BaseModel):
    click_id: str
    campaign_id: str
    amount_minor: int
    currency: str
    channel: Channel
    charged_at: AwareDatetime
    spent_minor: int | None = None
    """
    Витрати кампанії після списання
    """
    budget_minor: int | None = None


class OperationStatus(StrEnum):
    pending = 'pending'
    running = 'running'
    succeeded = 'succeeded'
    failed = 'failed'


class Kind(StrEnum):
    publication = 'publication'


class Operation(BaseModel):
    id: str
    kind: Kind
    campaign_id: str
    status: OperationStatus
    version: int
    result: dict[str, Any] | None = None
    created_at: AwareDatetime | None = None
    updated_at: AwareDatetime | None = None


class Notification(BaseModel):
    position: int
    kind: str
    """
    spend.updated, budget.exhausted, campaign.published, campaign.rejected, campaign.paused
    """
    payload: dict[str, Any]
    created_at: AwareDatetime


class NotificationPage(BaseModel):
    items: list[Notification]


class NotificationHead(BaseModel):
    position: int


class WsTicket(BaseModel):
    ticket: str
    expires_at: AwareDatetime


class Me(BaseModel):
    id: str
    login: str
    role: Role
    tz: str | None = None
