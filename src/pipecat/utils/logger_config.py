# logger_config.py - MUST be imported before any other module that imports loguru

import contextvars
import functools
import logging
import os
import sys
import traceback
from typing import Any, Dict, Optional

import logging_loki
from loguru import logger

# Create a context variable for call_id
# call_id_var = contextvars.ContextVar("call_id", default="unknown")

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


# Define a custom formatter function that guarantees call_id is present
def formatter(record: Dict[str, Any]) -> str:
    """Format log record with call_id, ensuring it exists."""
    # Always ensure extra dict exists
    if "extra" not in record:
        record["extra"] = {}

    call_id = record["extra"].get("call_id", "unknown")
    record["extra"]["tags"] = {
        "application": "pipecat",
        "call_id": call_id,
        "level": record["level"].name.lower(),
    }

    # Base format
    format_str = "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | <level>{level: <8}</level> | [{call_id}] | <cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>"

    # Replace {call_id} with the actual value
    return format_str.replace("{call_id}", call_id)


# Define a filter that adds call_id to all records
# def add_call_id(record):
#     """Add call_id to log record for all outputs"""
#     if "extra" not in record:
#         record["extra"] = {}

#     # Loguru applies bound extra values after any patch functions are run. So, if you set in bind, it will override the value added in this function
#     print("Message fron logger_config Call_id", record["extra"].get("call_id", "unknown"))
#     try:
#         call_id = call_id_var.get()
#     except Exception:
#         call_id = "unknown"

#     # Always ensure call_id exists in extra
#     record["extra"]["call_id"] = call_id
#     record["extra"]["tags"] = {
#         "application": "pipecat",
#         "call_id": call_id,
#         "level": record["level"].name.lower(),
#     }

#     return record


# Configure the logger with our custom filter
# logger = logger.patch(add_call_id)

# Add console handler with custom formatter
logger.add(sys.stderr, level="DEBUG", colorize=True, format=formatter, catch=True)

# Add file handler with custom formatter
logger.add(
    f"{log_directory}/pipecat.log",
    rotation="15 day",
    retention="30 days",
    level="DEBUG",
    format=formatter,
    mode="a",
    catch=True,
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

                # Always ensure extra dict exists
                if "extra" not in record:
                    record["extra"] = {}

                # Always ensure call_id exists with a default value
                call_id = record["extra"].get("call_id", "unknown")

                # Use the same tags as the filter adds
                tags = {
                    "application": "pipecat",
                    "call_id": call_id,
                    "level": record["level"].name.lower(),
                }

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
    logger.add(LokiSink().write, level="DEBUG", catch=True)


# Helper functions
# def set_call_context(call_id: str):
#     """Set call_id in context for logging."""
#     if call_id:
#         call_id_var.set(call_id)
#     return call_id_var.get()


# Decorator to set call_id in contextvar for each function call
# def with_call_id(func):
#     @functools.wraps(func)
#     async def wrapper(*args, **kwargs):
#         # Try to find call_id in arguments based on parameter names
#         call_id = None

#         # Check kwargs first
#         if "callback_call_id" in kwargs:
#             call_id = kwargs.get("callback_call_id")
#         elif "call_id" in kwargs:
#             call_id = kwargs.get("call_id")

#         # If not found in kwargs, check position args
#         # run_bot has callback_call_id as 4th arg
#         elif len(args) >= 4 and hasattr(func, "__name__") and func.__name__ == "run_bot":
#             call_id = args[3]

#         if call_id:
#             # Set the context variable for this async task
#             token = call_id_var.set(call_id)
#             try:
#                 # Log the function entry with the call_id
#                 logger.debug(f"Starting {func.__name__} with call_id: {call_id}")
#                 return await func(*args, **kwargs)
#             finally:
#                 # Reset to previous value when done
#                 call_id_var.reset(token)
#         else:
#             return await func(*args, **kwargs)

#     return wrapper


# Export these for use in other modules
__all__ = ["logger"]
