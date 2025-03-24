import json
import re
import socket
from datetime import datetime
from typing import Callable, Optional

import aiohttp
from cache import cache
from fastapi import HTTPException
from loguru import logger
from num_to_words import num_to_word as num2words
from openai.types.chat import ChatCompletionToolParam

from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.services.ai_services import TTSService
from pipecat.services.azure import AzureTTSService
from pipecat.services.cartesia import CartesiaHttpTTSService, CartesiaTTSService
from pipecat.services.deepgram import DeepgramTTSService
from pipecat.services.elevenlabs import ElevenLabsTTSService
from pipecat.services.google import GoogleTTSService
from pipecat.transcriptions.language import Language

from .response_handler import response_formatters


def get_vad_params(advanced_vad):
    if advanced_vad:
        # Params to use when the bot is speaking
        logger.debug("Setting Advanced VAD")
        vad_params_speaking = VADParams(
            confidence=0.75, start_secs=0.30, stop_secs=0.7, min_volume=0.6
        )
        vad_params_bot_silent = VADParams(
            confidence=0.65, start_secs=0.10, stop_secs=0.7, min_volume=0.5
        )
    else:
        vad_params_speaking = None
        vad_params_bot_silent = VADParams()

    return vad_params_speaking, vad_params_bot_silent


def call_config_validator(call_config):
    if call_config.get("language") in ["te-IN", "gu-IN", "kn-IN"]:
        if call_config.get("tts_provider") not in ["azure", "google"]:
            raise HTTPException(
                status_code=400,
                detail="For 'te-IN' or 'gu-IN' language, 'tts_provider' must be 'azure'",
            )
        if call_config.get("stt_provider") not in ["azure", "google"]:
            raise HTTPException(
                status_code=400,
                detail="For 'te-IN' or 'gu-IN' language, 'stt_provider' must be 'azure'",
            )


def convert_tools_for_llm_provider(tools, llm_provider):
    """Convert tools to provider-specific format.

    Args:
        tools: List of tools in format [{"name": str, "description": str, "parameters": dict}]
        llm_provider: One of "gemini" or "openai compatible like openai/groq"

    Returns:
        - For Google: List of {"function_declarations": [...]}
        - For OpenAI: List of ChatCompletionToolParam objects
    """
    # if llm_provider == "google":
    #     return [{"function_declarations": [tool]} for tool in tools]
    # else:
    return [
        ChatCompletionToolParam(
            type="function",
            function={
                "name": tool["name"],
                "description": tool["description"],
                "parameters": tool["parameters"],
            },
        )
        for tool in tools
    ]


def get_hostname():
    return socket.gethostname()


# Define a function to check if the text is in Hindi


# print(format_tts_text("23-October-2025", "en"))
# print(format_tts_text("31-October-2024", "hi"))
# print(format_tts_text("23-Oct", "en"))
# print(format_tts_text("23-10", "hi"))
# print(format_tts_text("23-10-2025", "en"))
# print(format_tts_text("23,00,000", "en"))
# print(format_tts_text("23000000", "hi"))
# print(format_tts_text("230,000", "hi"))
# print(format_tts_text("10.06", "hi"))
# print(format_tts_text("23.90", "hi"))
# print(format_tts_text("23.90", "en"))
# print(format_tts_text("100000", "en"))
# print(format_tts_text("25th lakhs", "hi"))
# print(format_tts_text("25th lakhs", "en"))
# print(format_tts_text("10%", "hi"))
# print(format_tts_text("25 %", "en"))
# print(format_tts_text("+919999876598", "en"))  # The +91 should be stripped off.
# print(format_tts_text("9999876598", "en"))
# print(format_tts_text("9999876598", "hi"))
# print(format_tts_text("121st Friday", "en"))
# print(format_tts_text("$12223.80", "en"))
# print(format_tts_text("₹23.08", "en"))
# print(format_tts_text("₹23 lakh", "en"))
# print(format_tts_text("₹23 lakhs", "en"))
# s = """
# Your order details are as follows:

# - **Order ID:** 1111
# - **Order Date:** 02-02-2025
# - **Amount:** ₹67,549
# - **Order Status:** Completed
# - **Payment Method:** UPI
# - **Masked Card Number:** XXXX-XXXX-XXXX-1111


# Since the order was completed before the promised timestamp of 04-02-2025, late fees are not applicable"""
async def get_cache_key(function_name, args):
    """Generate a cache key from function name and arguments.

    Args:
        function_name (str): Name of the function being called
        args (dict): Arguments passed to the function

    Returns:
        str: A unique cache key string
    """
    # Sort the args dictionary to ensure consistent keys
    sorted_args = dict(sorted(args.items()))
    args_str = json.dumps(sorted_args, sort_keys=True)
    return f"{function_name}:{args_str}"


async def make_api_request(
    session: aiohttp.ClientSession, method: str, url, headers, request_data=None
):
    """Make API request and return the JSON response."""
    if method.upper() == "GET":
        async with session.request(method, url, headers=headers) as response:
            response.raise_for_status()  # This will raise an HTTPError for 4xx/5xx responses
            return await response.json()
    else:
        async with session.request(method, url, headers=headers, json=request_data) as response:
            response.raise_for_status()  # This will raise an HTTPError for 4xx/5xx responses
            return await response.json()


async def cache_and_process_api_response(
    response_json, tool_config, function_name, args, use_cache, cache_ttl
):
    """Process API response: cache raw result and apply response handler if needed."""
    # Cache the raw result before applying response handler
    if use_cache:
        cache_key = await get_cache_key(function_name, args)
        await cache.set(cache_key, response_json, ttl=cache_ttl)
        logger.debug(f"Cached result for {function_name} with key {cache_key}, TTL {cache_ttl}s")

    # Apply response handler if specified
    response_handler = tool_config.get("response_formatter")
    if response_handler and response_handler in response_formatters:
        response_json = await response_formatters[response_handler](response_json, args)

    return response_json
