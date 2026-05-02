#
# Copyright (c) 2024–2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Knowlarity Voice Streaming WebSocket frame serializer.

Protocol:
    - Inbound: first frame is text metadata (callid / customer_number /
      virtual_number), then binary frames of 16-bit little-endian PCM at the
      IVR Stream Node's sample rate (default 16 kHz).
    - Outbound (all text JSON):
        * ``{"type": "playAudio", "data": {"audioContentType": "wav",
           "audioContent": "<base64-WAV>"}}``
        * ``{"type": "killAudio"}`` (barge-in flush)
        * ``{"type": "transfer", "data": {"destination": "<e164>"}}``
        * ``{"type": "disconnect"}``
"""

import base64
import io
import json
import wave
from typing import Optional

from pydantic import BaseModel

from pipecat.audio.utils import create_stream_resampler
from pipecat.frames.frames import (
    AudioRawFrame,
    CallTransferFrame,
    CancelFrame,
    EndFrame,
    Frame,
    InputAudioRawFrame,
    InterruptionFrame,
    OutputTransportMessageFrame,
    OutputTransportMessageUrgentFrame,
    StartFrame,
)
from pipecat.serializers.base_serializer import FrameSerializer, FrameSerializerType


class KnowlarityFrameSerializer(FrameSerializer):
    """Serializer for Knowlarity Voice Streaming WebSocket protocol."""

    class InputParams(BaseModel):
        knowlarity_sample_rate: int = 16000
        sample_rate: Optional[int] = None
        auto_hang_up: bool = True

    def __init__(
        self,
        stream_id: str,
        call_sid: Optional[str] = None,
        params: Optional[InputParams] = None,
    ):
        self._stream_id = stream_id
        self._call_sid = call_sid
        self._params = params or KnowlarityFrameSerializer.InputParams()

        self._knowlarity_sample_rate = self._params.knowlarity_sample_rate
        self._sample_rate = 0
        self._call_ended = False

        self._input_resampler = create_stream_resampler()
        self._output_resampler = create_stream_resampler()

    @property
    def type(self) -> FrameSerializerType:
        return FrameSerializerType.MIXED

    async def setup(self, frame: StartFrame):
        self._sample_rate = self._params.sample_rate or frame.audio_in_sample_rate

    def _pcm_to_wav(self, pcm: bytes) -> bytes:
        buf = io.BytesIO()
        with wave.open(buf, "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(2)
            wf.setframerate(self._knowlarity_sample_rate)
            wf.writeframes(pcm)
        return buf.getvalue()

    async def serialize(self, frame: Frame) -> str | bytes | None:
        if (
            self._params.auto_hang_up
            and not self._call_ended
            and isinstance(frame, (EndFrame, CancelFrame))
        ):
            self._call_ended = True
            return json.dumps({"type": "disconnect"})

        if isinstance(frame, CallTransferFrame):
            destination = (frame.target or "").strip()
            if not destination:
                return None
            return json.dumps(
                {"type": "transfer", "data": {"destination": destination}}
            )

        if isinstance(frame, InterruptionFrame):
            return json.dumps({"type": "killAudio"})

        if isinstance(frame, AudioRawFrame):
            if self._call_ended:
                return None
            resampled = await self._output_resampler.resample(
                frame.audio, frame.sample_rate, self._knowlarity_sample_rate
            )
            if not resampled:
                return None
            audio_b64 = base64.b64encode(self._pcm_to_wav(resampled)).decode("ascii")
            return json.dumps(
                {
                    "type": "playAudio",
                    "data": {"audioContentType": "wav", "audioContent": audio_b64},
                }
            )

        if isinstance(frame, (OutputTransportMessageFrame, OutputTransportMessageUrgentFrame)):
            return json.dumps(frame.message)

        return None

    async def deserialize(self, data: str | bytes) -> Frame | None:
        if isinstance(data, bytes):
            resampled = await self._input_resampler.resample(
                data, self._knowlarity_sample_rate, self._sample_rate
            )
            if not resampled:
                return None
            return InputAudioRawFrame(
                audio=resampled,
                num_channels=1,
                sample_rate=self._sample_rate,
            )
        return None
