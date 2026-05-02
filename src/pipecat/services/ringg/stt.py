#
# Copyright (c) 2024–2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Ringg speech-to-text service implementation (ringglabs SDK)."""

import asyncio
from typing import AsyncGenerator, Optional

from loguru import logger
from pydantic import BaseModel

from pipecat.frames.frames import (
    CancelFrame,
    EndFrame,
    ErrorFrame,
    Frame,
    InterimTranscriptionFrame,
    StartFrame,
    TranscriptionFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.stt_service import STTService
from pipecat.utils.time import time_now_iso8601
from pipecat.utils.tracing.service_decorators import traced_stt

from ringglabs.stt import (
    AckEvent,
    AsyncClient,
    ErrorEvent,
    PongEvent,
    ReadyEvent,
    TranscriptEvent,
)
from ringglabs.stt.errors import (
    ApiError,
    ProtocolError,
    TimeoutError as RinggTimeoutError,
    TransportError,
)

try:
    import websockets
except ModuleNotFoundError as e:
    logger.error(f"Exception: {e}")
    logger.error("In order to use Ringg STT, you need to `pip install websockets`.")
    raise Exception(f"Missing module: {e}")


class RinggSTTParams(BaseModel):
    """Configuration parameters for Ringg Parakeet (SDK) STT service.

    Parameters:
        api_key: API key for authentication.
        encoding: Audio encoding format (default: int16 for PCM signed 16-bit).
        language: Language for transcription (default: Hindi).
        mode: Processing mode (default: on_final).
        vad_tail_sil_ms: Trailing silence (ms) used by server VAD.
        vad_confidence: VAD confidence threshold.
        enable_cap_punc: Whether to enable capitalization/punctuation.
        accept_client_vad_events: If True, the server uses client-sent VAD
            events (start/stop speaking) for endpointing.
    """

    api_key: str = ""
    encoding: str = "int16"
    language: str = "hi"
    mode: str = "on_final"
    vad_tail_sil_ms: int = 200
    vad_confidence: float = 0.55
    enable_cap_punc: bool = True
    accept_client_vad_events: bool = True


class RinggSTTService(STTService):
    """Speech-to-Text service using the ringglabs SDK (Parakeet backend).

    This service delegates WebSocket transport, handshake, and event parsing
    to the official ``ringglabs`` SDK (``AsyncClient`` / ``AsyncStreamSession``).
    It forwards Pipecat VAD frames as ``start_speaking``/``stop_speaking``
    events to the server, which in ``on_final`` mode uses them as the cue to
    emit final transcripts.
    """

    def __init__(
        self,
        *,
        base_url: str = None,
        sample_rate: Optional[int] = None,
        params: Optional[RinggSTTParams] = None,
        **kwargs,
    ):
        super().__init__(sample_rate=sample_rate, **kwargs)
        params = params or RinggSTTParams()

        self.logger.debug(f"Initializing Ringg STT with base_url: {base_url}")

        self._base_url = base_url
        self._params = params
        self._client: Optional[AsyncClient] = None
        self._session = None
        self._receive_task = None
        self._request_id: Optional[str] = None

        self.set_model_name("ringg-stt")

    async def start(self, frame: StartFrame):
        """Start the SDK-backed STT session."""
        await super().start(frame)
        if self._session is not None:
            return

        try:
            self._client = AsyncClient(
                base_url=self._base_url,
                api_key=self._params.api_key or None,
            )
            self._session = self._client.stream(
                sample_rate=self.sample_rate,
                encoding=self._params.encoding,
                language=self._params.language,
                mode=self._params.mode,
                vad_tail_sil_ms=self._params.vad_tail_sil_ms,
                vad_confidence=self._params.vad_confidence,
                enable_cap_punc=self._params.enable_cap_punc,
                accept_client_vad_events=self._params.accept_client_vad_events,
                api_key=self._params.api_key or None,
            )

            ready: ReadyEvent = await self._session.open()
            self._request_id = ready.request_id
            self.logger.debug(
                f"Ringg STT connected, request_id: {self._request_id}"
            )

            if not self._receive_task:
                self._receive_task = self.create_task(self._receive_task_handler())

            await self._call_event_handler("on_connected")

        except ApiError as e:
            self.logger.error(f"Ringg STT: API error during connect: {e}")
            await self._call_event_handler("on_connection_error", str(e))
            await self._cleanup()
        except RinggTimeoutError as e:
            self.logger.error(f"Ringg STT: Connection timeout: {e}")
            await self._call_event_handler("on_connection_error", "Connection timeout")
            await self._cleanup()
        except (TransportError, ProtocolError) as e:
            self.logger.error(f"Ringg STT: Transport/protocol error: {e}")
            await self._call_event_handler("on_connection_error", str(e))
            await self._cleanup()
        except Exception as e:
            self.logger.error(f"Ringg STT: Connection error: {e}")
            await self._call_event_handler("on_connection_error", str(e))
            await self._cleanup()

    async def _cleanup(self):
        """Close the SDK session and client."""
        if self._session is not None:
            try:
                await self._session.end("end")
            except Exception:
                pass
            try:
                await self._session.close()
            except Exception:
                pass
            self._session = None

        if self._client is not None:
            try:
                await self._client.close()
            except Exception:
                pass
            self._client = None

        if self._receive_task:
            if self._receive_task != asyncio.current_task():
                await self._receive_task
            self._receive_task = None

        self._request_id = None
        self.logger.debug("Disconnected from Ringg STT")
        await self._call_event_handler("on_disconnected")

    async def stop(self, frame: EndFrame):
        """Stop the SDK-backed STT session."""
        await super().stop(frame)
        await self._cleanup()

    async def cancel(self, frame: CancelFrame):
        """Cancel the SDK-backed STT session immediately."""
        await super().cancel(frame)
        await self._cleanup()

    async def run_stt(self, audio: bytes) -> AsyncGenerator[Frame, None]:
        """Send audio bytes to the SDK session."""
        await self.start_processing_metrics()
        if self._session is not None:
            try:
                await self._session.send_audio(audio)
            except TransportError as e:
                self.logger.warning(f"Ringg STT: Transport closed while sending audio: {e}")
            except websockets.exceptions.ConnectionClosed:
                self.logger.warning("Ringg STT: WebSocket closed while sending audio")
            except Exception as e:
                self.logger.error(f"Ringg STT: Error sending audio: {e}")
        await self.stop_processing_metrics()

        yield None

    @traced_stt
    async def _handle_transcription(
        self, transcript: str, is_final: bool, language: Optional[str] = None
    ):
        """Handle a transcription result with tracing."""
        pass

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        """Forward Pipecat VAD events to the SDK session.

        Handles:
        - UserStartedSpeakingFrame: session.start_speaking()
        - UserStoppedSpeakingFrame: session.stop_speaking()
        """
        await super().process_frame(frame, direction)

        if self._session is None:
            return

        try:
            if isinstance(frame, UserStartedSpeakingFrame):
                await self._session.start_speaking()
            elif isinstance(frame, UserStoppedSpeakingFrame):
                await self._session.stop_speaking()
        except TransportError as e:
            self.logger.warning(f"Ringg STT: Transport closed while sending VAD event: {e}")
        except Exception as e:
            self.logger.error(f"Ringg STT: Error sending VAD event: {e}")

    async def _receive_task_handler(self):
        """Consume typed events from the SDK session."""
        if self._session is None:
            return

        try:
            async for event in self._session.events():
                if isinstance(event, TranscriptEvent):
                    transcription = event.transcription or ""
                    self.logger.debug(
                        f"Ringg STT: Received transcript event: '{transcription}' "
                        f"(final={event.is_final})"
                    )
                    if not transcription.strip():
                        continue

                    if event.is_final:
                        await self.push_frame(
                            TranscriptionFrame(
                                text=transcription,
                                user_id=self._user_id,
                                timestamp=time_now_iso8601(),
                            )
                        )
                        await self._handle_transcription(
                            transcription,
                            is_final=True,
                            language=event.language or self._params.language,
                        )
                        await self.stop_processing_metrics()
                    else:
                        await self.push_frame(
                            InterimTranscriptionFrame(
                                text=transcription,
                                user_id=self._user_id,
                                timestamp=time_now_iso8601(),
                            )
                        )

                elif isinstance(event, (AckEvent, PongEvent)):
                    pass

                elif isinstance(event, ErrorEvent):
                    self.logger.error(
                        f"Ringg STT: SDK error [{event.code}]: {event.detail}"
                    )
                    await self.push_error(
                        ErrorFrame(f"Ringg STT: {event.detail}")
                    )

                elif isinstance(event, ReadyEvent):
                    self.logger.debug("Ringg STT: Received additional ready event")

                else:
                    self.logger.warning(
                        f"Ringg STT: Unknown event type: {type(event).__name__}"
                    )

        except RinggTimeoutError as e:
            self.logger.warning(f"Ringg STT: Receive timeout: {e}")
        except TransportError:
            self.logger.debug("Ringg STT: Session closed")
        except Exception as e:
            self.logger.error(f"Ringg STT: Receive error: {e}")
            await self.push_error(
                ErrorFrame(f"Ringg STT: {e}")
            )
