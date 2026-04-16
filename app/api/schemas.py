from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.domain.enums import EventSource, EventType, PaymentStatus
from app.domain.events import ProcessingStats


class SubmitEventRequest(BaseModel):
    model_config = ConfigDict(
        use_enum_values=True,
        str_strip_whitespace=True,
    )

    payment_id: str
    event_type: EventType
    amount: Decimal = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    customer_id: str
    idempotency_key: str
    source: EventSource = EventSource.API
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("currency")
    @classmethod
    def normalize_currency(cls, value: str) -> str:
        return value.upper()

    @field_validator("payment_id", "customer_id", "idempotency_key")
    @classmethod
    def ensure_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("value must not be blank")
        return value


class SubmitEventResponse(BaseModel):
    event_id: str
    payment_id: str
    accepted: bool
    queued_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class PaymentStatusResponse(BaseModel):
    payment_id: str
    customer_id: str
    amount: Decimal
    currency: str
    status: PaymentStatus
    created_at: datetime
    updated_at: datetime


class StatsResponse(BaseModel):
    received: int
    queued: int
    processed: int
    retried: int
    dead_lettered: int
    duplicates: int
    failed: int
    timed_out: int

    @classmethod
    def from_stats(cls, stats: ProcessingStats) -> "StatsResponse":
        return cls(**stats.model_dump())


class HealthResponse(BaseModel):
    status: str
    queue_size: int
    accepting_events: bool
    