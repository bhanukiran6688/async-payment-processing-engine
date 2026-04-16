import logging

from fastapi import APIRouter, HTTPException, Request, status

from app.api.schemas import (
    HealthResponse,
    PaymentStatusResponse,
    StatsResponse,
    SubmitEventRequest,
    SubmitEventResponse,
)
from app.domain.events import PaymentEventCreate

router = APIRouter()
logger = logging.getLogger(__name__)


@router.get("/health", response_model=HealthResponse)
async def health(request: Request) -> HealthResponse:
    queue_manager = request.app.state.queue_manager
    return HealthResponse(
        status="ok",
        queue_size=queue_manager.qsize(),
        accepting_events=queue_manager.is_accepting_events(),
    )


@router.get("/stats", response_model=StatsResponse)
async def get_stats(request: Request) -> StatsResponse:
    stats_service = request.app.state.stats_service
    stats = await stats_service.snapshot()
    return StatsResponse.from_stats(stats)


@router.get("/payments/{payment_id}", response_model=PaymentStatusResponse)
async def get_payment_status(
    payment_id: str,
    request: Request,
) -> PaymentStatusResponse:
    repository = request.app.state.repository
    payment = await repository.get_payment(payment_id)

    if payment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"payment '{payment_id}' not found",
        )

    return PaymentStatusResponse(**payment.model_dump())


@router.post(
    "/events",
    response_model=SubmitEventResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def submit_event(
    payload: SubmitEventRequest,
    request: Request,
) -> SubmitEventResponse:
    simulator = request.app.state.simulator

    event = PaymentEventCreate(
        payment_id=payload.payment_id,
        event_type=payload.event_type,
        amount=payload.amount,
        currency=payload.currency,
        customer_id=payload.customer_id,
        source=payload.source,
        idempotency_key=payload.idempotency_key,
        metadata=payload.metadata,
    ).to_event()

    await simulator.submit(event)

    logger.info(
        "event accepted",
        extra={
            "event_id": event.event_id,
            "payment_id": event.payment_id,
            "event_type": event.event_type,
        },
    )

    return SubmitEventResponse(
        event_id=event.event_id,
        payment_id=event.payment_id,
        accepted=True,
    )
