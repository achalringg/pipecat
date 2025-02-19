import socket

from fastapi import HTTPException
from loguru import logger
from openai.types.chat import ChatCompletionToolParam

from pipecat.audio.vad.vad_analyzer import VADParams


def get_vad_params(advanced_vad):
    if advanced_vad:
        # Params to use when the bot is speaking
        logger.debug("Setting Advanced VAD")
        vad_params_speaking = VADParams(
            confidence=0.75, start_secs=0.30, stop_secs=0.8, min_volume=0.6
        )
        vad_params_bot_silent = VADParams(
            confidence=0.65, start_secs=0.10, stop_secs=0.8, min_volume=0.5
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
    if llm_provider == "google":
        return [{"function_declarations": [tool]} for tool in tools]
    else:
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


import socket  # Still needed for error handling


def get_hostname():
    return socket.gethostname()
