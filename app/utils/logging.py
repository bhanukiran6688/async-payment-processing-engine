import logging
from typing import Any

from app.utils.config import get_settings
from app.utils.json_logger import JsonFormatter


# FEATURE: Structured logging
def configure_logging() -> None:
    settings = get_settings()

    root_logger = logging.getLogger()
    root_logger.setLevel(settings.log_level.upper())

    if root_logger.handlers:
        root_logger.handlers.clear()

    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root_logger.addHandler(handler)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def log_event(
    logger: logging.Logger,
    level: int,
    message: str,
    *,
    event_name: str | None = None,
    payment_id: str | None = None,
    event_id: str | None = None,
    worker_name: str | None = None,
    retry_count: int | None = None,
    status: str | None = None,
    details: dict[str, Any] | None = None,
    exc_info: Any = None,
) -> None:
    extra = {
        "event_name": event_name,
        "payment_id": payment_id,
        "event_id": event_id,
        "worker_name": worker_name,
        "retry_count": retry_count,
        "status": status,
        "details": details or {},
    }

    logger.log(level, message, extra=extra, exc_info=exc_info)
    