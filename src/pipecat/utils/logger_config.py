# logger_config.py - MUST be imported before any other module that imports loguru

import contextvars
import functools
import logging
import os
import sys
import traceback
from typing import Any, Dict, Optional

from loguru import logger
from loki_logger_handler.formatters.loguru_formatter import LoguruFormatter
from loki_logger_handler.loki_logger_handler import LokiLoggerHandler
import datetime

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


def format_timestamp(ts=None):
    """
    Convert a timestamp to a formatted string with milliseconds.

    Args:
        ts (float, optional): Unix timestamp in seconds. If None, uses current time.

    Returns:
        str: Formatted timestamp string with milliseconds
    """
    if ts is None:
        # Use current time if no timestamp provided
        dt_obj = datetime.datetime.now()
    else:
        # Convert Unix timestamp to datetime
        dt_obj = datetime.datetime.fromtimestamp(ts)

    # Format the base timestamp
    formatted_time = dt_obj.strftime("%Y-%m-%d %H:%M:%S")

    # Add milliseconds
    millis = f"{int(dt_obj.microsecond / 1000):03d}"

    # Combine the formatted time with milliseconds
    return f"{formatted_time}.{millis}"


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
# logger.add(sys.stderr, level="DEBUG", colorize=True, format=formatter, catch=True)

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
    # Static labels to attach to all logs
    static_labels = {"application": "pipecat"}

   class CustomLoguruFormatter(LoguruFormatter):
       def format(self, record):
           try:
               formatted, loki_metadata = super().format(record)
               # Get message with fallback
               original_message = formatted.get('message', 'No message available')
               # Build new message with safe gets for all fields
               formatted["message"] = (
                   f"{formatted.get('level', 'INFO'):<8}|"
                   f"[{formatted.get('call_id', 'unknown')}] | "
                   f"{formatted.get('name', 'unknown')}:{formatted.get('function', 'unknown')}:{formatted.get('line', '')} - "
                   f"{original_message}"
               )
               return formatted, loki_metadata
           except Exception as e:
               print("Error in CustomLoguruFormatter ormat",e)
               # Fallback in case of any formatting error
               return {"message": f"Logging error: {str(e)}"}, {}




    loki_handler = LokiLoggerHandler(
        url=LOKI_URL,
        labels=static_labels,
        label_keys={},  # Additional log record keys to extract as labels if needed
        timeout=10,  # Timeout in seconds for batching
        default_formatter=CustomLoguruFormatter(),
    )
    # Configure Loguru to send logs to Loki (with JSON serialization)
    logger.configure(
        handlers=[{"sink": loki_handler, "serialize": True, "level": "DEBUG", "catch": True}]
    )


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
