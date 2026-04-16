import json
import logging
from datetime import UTC, datetime
from typing import Any


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        if hasattr(record, "event_name"):
            payload["event_name"] = record.event_name

        if hasattr(record, "payment_id"):
            payload["payment_id"] = record.payment_id

        if hasattr(record, "event_id"):
            payload["event_id"] = record.event_id

        if hasattr(record, "worker_name"):
            payload["worker_name"] = record.worker_name

        if hasattr(record, "retry_count"):
            payload["retry_count"] = record.retry_count

        if hasattr(record, "status"):
            payload["status"] = record.status

        if hasattr(record, "details") and isinstance(record.details, dict):
            payload["details"] = record.details

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, ensure_ascii=False)
    