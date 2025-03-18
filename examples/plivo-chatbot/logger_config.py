# logger_config.py - MUST be imported before any other module that imports loguru

import contextvars
import functools
import logging
import os
import sys
import traceback
from typing import Optional
import logging_loki
from loguru import logger

# Create a context variable for call_id
call_id_var = contextvars.ContextVar("call_id", default="unknown")

# Set up log directory
log_directory = os.getenv("LOG_DIRECTORY", "/tmp/logs")
os.makedirs(log_directory, exist_ok=True)

# Get Grafana host from environment
GRAFANA_HOST = os.getenv("GRAFANA_HOST", "").strip()

# Remove default handler
try:
    logger.remove(0)
except ValueError:
    pass


# Define a filter that adds call_id from contextvar to log records
def add_call_id(record):
    """Add call_id to log record for both console and Loki output"""
    if "extra" not in record:
        record["extra"] = {}

    try:
        call_id = call_id_var.get()
    except Exception:
        call_id = "unknown"

    record["extra"].update(
        {
            "call_id": call_id,
            "tags": {
                "application": "pipecat",
                "call_id": call_id,
                "level": record["level"].name.lower(),
            },
        }
    )
    return record


# Configure the logger with the call_id filter
# This ensures EVERY instance of logger gets this filter
logger = logger.configure(patcher=add_call_id)

# Add console handler
logger.add(
    sys.stderr,
    format="<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | <level>{level: <8}</level> | [call_id:{extra[call_id]}] | <cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>",
    level="DEBUG",
    colorize=True,
    enqueue=True,
)

# Add file handler
logger.add(
    f"{log_directory}/pipecat.log",
    format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level: <8} | [call_id:{extra[call_id]}] | {name}:{function}:{line} - {message}",
    rotation="15 day",
    retention="30 days",
    level="DEBUG",
    enqueue=True,
)

# Add Loki handler if GRAFANA_HOST is set
if GRAFANA_HOST:
    LOKI_URL = f"http://{GRAFANA_HOST}:3100/loki/api/v1/push"

    class LokiSink:
        def __init__(self):
            self.handler = logging_loki.LokiHandler(
                url=LOKI_URL, version="1", tags={"application": "pipecat"}
            )

        def write(self, message):
            try:
                record = message.record
                call_id = record["extra"].get("call_id", "unknown")
                tags = record["extra"].get("tags", {})

                # Create logging record
                log_record = logging.LogRecord(
                    name=record["name"],
                    level=record["level"].no,
                    pathname=record["file"].path,
                    lineno=record["line"],
                    msg=record["message"],
                    args=(),
                    exc_info=None,
                )

                # Add tags for Loki
                log_record.tags = tags

                self.handler.emit(log_record)
            except Exception as e:
                print(f"Error in LokiSink.write: {e}", file=sys.stderr)
                traceback.print_exc()

    # Add Loki sink
    logger.add(LokiSink().write, level="DEBUG")


# Helper functions
def set_call_context(call_id: str):
    """Set call_id in context for logging."""
    if call_id:
        call_id_var.set(call_id)
    return call_id_var.get()


# Decorator to set call_id in contextvar for each function call
def with_call_id(func):
    @functools.wraps(func)
    async def wrapper(*args, **kwargs):
        # Try to find call_id in arguments based on parameter names
        call_id = None

        # Check kwargs first
        if "callback_call_id" in kwargs:
            call_id = kwargs.get("callback_call_id")
        elif "call_id" in kwargs:
            call_id = kwargs.get("call_id")

        # If not found in kwargs, check position args
        # run_bot has callback_call_id as 4th arg
        elif len(args) >= 4 and hasattr(func, "__name__") and func.__name__ == "run_bot":
            call_id = args[3]

        if call_id:
            # Set the context variable for this async task
            token = call_id_var.set(call_id)
            try:
                # Log the function entry with the call_id
                logger.debug(f"Starting {func.__name__} with call_id: {call_id}")
                return await func(*args, **kwargs)
            finally:
                # Reset to previous value when done
                call_id_var.reset(token)
        else:
            return await func(*args, **kwargs)

    return wrapper


# Export these for use in other modules
__all__ = ["logger", "call_id_var", "set_call_context", "with_call_id"]
