import logging

import structlog

from app.core.services.posters.vk_logging import suppress_http_client_logs
from app.core.settings import get_settings


def _merge_context_except_pipeline(logger, method_name, event):
    # These events have their own bounded, explicitly validated context.
    # Generic request context may contain user bytes or credentials.
    if event.get("event") == "catruler_vk_pipeline":
        return event
    return structlog.contextvars.merge_contextvars(logger, method_name, event)


def setup_logging(*, stream=None, json_output=False) -> None:
    settings = get_settings()
    log_level = getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO)

    # Provider URLs may contain upload grants or bot tokens. Only log the
    # sanitized, task-specific results emitted by our application.
    suppress_http_client_logs()

    structlog.configure(
        processors=[
            _merge_context_except_pipeline,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            (
                structlog.dev.ConsoleRenderer()
                if settings.DEV_MODE and not json_output
                else structlog.processors.JSONRenderer()
            ),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(file=stream),
    )

    logging.basicConfig(
        format="%(message)s",
        level=log_level,
    )
