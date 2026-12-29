"""Standard Python JSON logging; labels and free text must be credential-free."""

import json
import logging
from collections.abc import Mapping
from typing import Any, TextIO

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.helpers import (
    format_timestamp,
    mask_sensitive_values,
    to_json_serializable,
    utc_now,
)
from lakehouse_framework.common.validators import validate_non_empty_string


class JsonFormatter(logging.Formatter):
    """Mask structured values and omit exception text and traceback payloads."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": format_timestamp(utc_now()),
            "level": record.levelname,
            "logger": record.name,
            "event": record.getMessage(),
            **getattr(record, "lakehouse", {}),
        }
        if record.exc_info and record.exc_info[0]:
            payload["exception_type"] = record.exc_info[0].__name__
        return json.dumps(to_json_serializable(mask_sensitive_values(payload)), allow_nan=False)


class StructuredLogger:
    def __init__(self, logger: logging.Logger, context: ExecutionContext) -> None:
        self.logger = logger
        self._context = context.to_dict()

    def log(
        self,
        level: str,
        event: str,
        *,
        details: Mapping[str, Any] | None = None,
        error: BaseException | None = None,
    ) -> None:
        validate_non_empty_string(event, "event")
        number = _level(level)
        if not self.logger.isEnabledFor(number):
            return
        payload = {"context": self._context, "details": details or {}}
        if error is not None:
            payload["failure"] = {"exception_type": type(error).__name__}
        safe = to_json_serializable(mask_sensitive_values(payload))
        self.logger.log(number, event, extra={"lakehouse": safe})


def _level(value: str) -> int:
    if value not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        raise ValueError("Log level must be DEBUG, INFO, WARNING, ERROR or CRITICAL.")
    return logging.getLevelNamesMapping()[value]


def get_structured_logger(
    name: str,
    context: ExecutionContext,
    *,
    level: str = "INFO",
    stream: TextIO | None = None,
) -> StructuredLogger:
    """Configure this named logger only; replace our own handler on repeated calls."""
    validate_non_empty_string(name, "logger name")
    number = _level(level)
    logger = logging.getLogger(name)
    for handler in tuple(logger.handlers):
        if getattr(handler, "_lakehouse_handler", False):
            logger.removeHandler(handler)
            handler.close()
    handler = logging.StreamHandler(stream)
    handler._lakehouse_handler = True
    handler.setFormatter(JsonFormatter())
    logger.addHandler(handler)
    logger.setLevel(number)
    logger.propagate = False
    return StructuredLogger(logger, context)
