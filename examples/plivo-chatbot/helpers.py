from pipecat.audio.vad.vad_analyzer import VADParams
from loguru import logger


def get_vad_params(advanced_vad):
    if advanced_vad:
        # Params to use when the bot is speaking
        logger.debug("Setting Advanced VAD")
        vad_params_speaking = VADParams(
            confidence=0.75, start_secs=0.30, stop_secs=0.8, min_volume=0.65
        )
        vad_params_bot_silent = VADParams(
            confidence=0.7, start_secs=0.15, stop_secs=0.8, min_volume=0.6
        )
    else:
        vad_params_speaking = None
        vad_params_bot_silent = VADParams()

    return vad_params_speaking, vad_params_bot_silent
