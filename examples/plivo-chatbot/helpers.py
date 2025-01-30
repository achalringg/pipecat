from pipecat.audio.vad.vad_analyzer import VADParams
from loguru import logger
from fastapi import HTTPException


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
    if call_config.get("language") in ["te-IN", "gu-IN"]:
        if call_config.get("tts_provider") != "azure":
            raise HTTPException(
                status_code=400,
                detail="For 'te-IN' or 'gu-IN' language, 'tts_provider' must be 'azure'",
            )
        if call_config.get("stt_provider") != "azure":
            raise HTTPException(
                status_code=400,
                detail="For 'te-IN' or 'gu-IN' language, 'stt_provider' must be 'azure'",
            )
