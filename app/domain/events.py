from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.domain.enums import EventSource, EventType, PaymentStatus


class PaymentEvent(BaseModel):
    model_config = ConfigDict(
        use_enum_values=True,
        str_strip_whitespace=True,
        validate_assignment=True,
    )

    event_id: str = Field(default_factory=lambda: str(uuid4()))
    payment_id: str
    event_type: EventType
    amount: Decimal = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    customer_id: str
    status: PaymentStatus = PaymentStatus.PENDING
    retry_count: int = Field(default=0, ge=0)
    source: EventSource = EventSource.API
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    idempotency_key: str
    processing_attempt: int = Field(default=0, ge=0)
    failure_reason: str | None = None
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


class PaymentEventCreate(BaseModel):
    model_config = ConfigDict(
        use_enum_values=True,
        str_strip_whitespace=True,
    )

    payment_id: str
    event_type: EventType
    amount: Decimal = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    customer_id: str
    source: EventSource = EventSource.API
    idempotency_key: str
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

    def to_event(self) -> PaymentEvent:
        return PaymentEvent(
            payment_id=self.payment_id,
            event_type=self.event_type,
            amount=self.amount,
            currency=self.currency,
            customer_id=self.customer_id,
            source=self.source,
            idempotency_key=self.idempotency_key,
            metadata=self.metadata,
        )


class PaymentRecord(BaseModel):
    model_config = ConfigDict(use_enum_values=True)

    payment_id: str
    customer_id: str
    amount: Decimal
    currency: str
    status: PaymentStatus
    created_at: datetime
    updated_at: datetime


class EventHistoryRecord(BaseModel):
    model_config = ConfigDict(use_enum_values=True)

    event_id: str
    payment_id: str
    event_type: EventType
    status: PaymentStatus
    retry_count: int
    processing_attempt: int
    source: EventSource
    idempotency_key: str
    failure_reason: str | None
    created_at: datetime
    updated_at: datetime


class DeadLetterRecord(BaseModel):
    model_config = ConfigDict(use_enum_values=True)

    event_id: str
    payment_id: str
    event_type: EventType
    reason: str
    payload: dict[str, Any]
    failed_at: datetime


class ProcessingStats(BaseModel):
    received: int = 0
    queued: int = 0
    processed: int = 0
    retried: int = 0
    dead_lettered: int = 0
    duplicates: int = 0
    failed: int = 0
    timed_out: int = 0
    