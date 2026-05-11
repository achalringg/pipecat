#
# Copyright (c) 2024–2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Hamsa Text-to-Speech service implementation.

This module implements text-to-speech synthesis using the Hamsa API.
Hamsa specializes in Arabic voice synthesis with multiple regional
dialects and a roster of native speakers.
"""

import asyncio
import io
import wave
from typing import AsyncGenerator, Literal, Optional

import aiohttp
from loguru import logger
from pydantic import BaseModel, Field
from typing_extensions import override

from pipecat.frames.frames import (
    CancelFrame,
    EndFrame,
    ErrorFrame,
    Frame,
    TTSAudioRawFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
)
from pipecat.services.tts_service import TTSService
from pipecat.utils.tracing.service_decorators import traced_tts

HamsaDialect = Literal[
    "pls", "egy", "syr", "irq", "jor", "leb", "ksa", "uae", "bah", "qat", "msa"
]


class HamsaTTSService(TTSService):
    """Hamsa Text-to-Speech service implementation.

    This service uses the Hamsa API for Arabic-focused text-to-speech via
    HTTP POST. It returns a complete WAV blob per request, which is decoded
    to raw PCM and emitted as a single TTSAudioRawFrame.

    Features:
    - Native Arabic voices with regional dialect selection
    - Uses HTTP POST requests (not streaming)
    - Optional Mu-Law signal processing toggle

    Args:
        api_key: Hamsa API key for authentication
        voice_id: Hamsa speaker name (e.g. "Mariam", "Amjad") or cloned voice ID
        params: Additional generation parameters (dialect, mulaw)
        base_url: Hamsa API base URL
        aiohttp_session: Optional aiohttp session for connection pooling
        **kwargs: Additional arguments passed to TTSService
    """

    class InputParams(BaseModel):
        dialect: Optional[HamsaDialect] = Field(
            default=None,
            description="Regional Arabic dialect code (e.g. 'egy', 'ksa', 'msa')",
        )
        mulaw: bool = Field(
            default=False,
            description="Whether Hamsa should apply Mu-Law signal processing",
        )

    def __init__(
        self,
        *,
        api_key: str,
        voice_id: str,
        params: Optional["HamsaTTSService.InputParams"] = None,
        base_url: str = "https://api.tryhamsa.com",
        aiohttp_session: Optional[aiohttp.ClientSession] = None,
        **kwargs,
    ):
        super().__init__(**kwargs)

        params = params or HamsaTTSService.InputParams()

        self._api_key = api_key
        self._base_url = base_url.rstrip("/")
        self._aiohttp_session = aiohttp_session
        self._endpoint = f"{self._base_url}/v1/realtime/tts"

        self.set_voice(voice_id)

        self._settings = {
            "dialect": params.dialect,
            "mulaw": params.mulaw,
        }

    def can_generate_metrics(self) -> bool:
        """Hamsa TTS supports TTFB and usage metrics."""
        return True

    async def stop(self, frame: EndFrame):
        """Stop the Hamsa TTS service."""
        await super().stop(frame)

    async def cancel(self, frame: CancelFrame):
        """Cancel the Hamsa TTS service."""
        await super().cancel(frame)

    @traced_tts
    @override
    async def run_tts(self, text: str) -> AsyncGenerator[Frame, None]:
        """Run text-to-speech synthesis on the provided text.

        Args:
            text: The text to synthesize

        Yields:
            Frame: TTSStartedFrame, TTSAudioRawFrame(s), TTSStoppedFrame, or
                ErrorFrame on failure
        """
        logger.debug(f"{self}: Generating Hamsa TTS [{text}]")

        payload = {"text": text, "speaker": self._voice_id}
        if self._settings["dialect"]:
            payload["dialect"] = self._settings["dialect"]
        if self._settings["mulaw"]:
            payload["mulaw"] = True

        headers = {
            "Authorization": f"Token {self._api_key}",
            "Content-Type": "application/json",
        }

        await self.start_ttfb_metrics()
        yield TTSStartedFrame()

        session = self._aiohttp_session
        should_close_session = False
        if not session:
            session = aiohttp.ClientSession()
            should_close_session = True

        try:
            try:
                async with session.post(
                    self._endpoint,
                    json=payload,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as response:
                    if response.status == 200:
                        wav_bytes = await response.read()
                    elif response.status == 401:
                        error_msg = "Hamsa TTS authentication failed - check API key"
                        logger.error(error_msg)
                        yield ErrorFrame(error=error_msg)
                        return
                    elif response.status == 400:
                        error_text = await response.text()
                        error_msg = f"Hamsa TTS bad request: {error_text}"
                        logger.error(error_msg)
                        yield ErrorFrame(error=error_msg)
                        return
                    else:
                        error_text = await response.text()
                        error_msg = (
                            f"Hamsa TTS request failed: {response.status} - {error_text}"
                        )
                        logger.error(error_msg)
                        yield ErrorFrame(error=error_msg)
                        return
            finally:
                if should_close_session:
                    await session.close()

            await self.stop_ttfb_metrics()
            await self.start_tts_usage_metrics(text)

            pcm, sample_rate, num_channels = _decode_wav(wav_bytes)
            yield TTSAudioRawFrame(
                audio=pcm,
                sample_rate=sample_rate,
                num_channels=num_channels,
            )

        except asyncio.TimeoutError:
            error_msg = "Hamsa TTS request timed out"
            logger.error(error_msg)
            yield ErrorFrame(error=error_msg)

        except aiohttp.ClientError as e:
            error_msg = f"Hamsa TTS client error: {str(e)}"
            logger.error(error_msg)
            yield ErrorFrame(error=error_msg)

        except Exception as e:
            error_msg = f"Hamsa TTS unexpected error: {str(e)}"
            logger.error(error_msg)
            yield ErrorFrame(error=error_msg)

        finally:
            yield TTSStoppedFrame()


def _decode_wav(wav_bytes: bytes) -> tuple[bytes, int, int]:
    """Strip the WAV container and return (pcm_bytes, sample_rate, num_channels)."""
    with wave.open(io.BytesIO(wav_bytes), "rb") as wf:
        sample_rate = wf.getframerate()
        num_channels = wf.getnchannels()
        pcm = wf.readframes(wf.getnframes())
    return pcm, sample_rate, num_channels
