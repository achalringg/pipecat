#
# Copyright (c) 2024–2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Asterisk WebSocket channel frame serialization interfaces for Pipecat.

This module targets Asterisk 22.8+ which uses JSON-formatted control commands
and events instead of the legacy plain-text space-separated format.
"""

import json
from typing import Optional

from loguru import logger
from pydantic import BaseModel

from pipecat.audio.dtmf.types import KeypadEntry
from pipecat.audio.utils import (
    alaw_to_pcm,
    create_stream_resampler,
    pcm_to_alaw,
    pcm_to_ulaw,
    ulaw_to_pcm,
)
from pipecat.frames.frames import (
    AudioRawFrame,
    CancelFrame,
    EndFrame,
    Frame,
    InputAudioRawFrame,
    InputDTMFFrame,
    InputTransportMessageFrame,
    InterruptionFrame,
    StartFrame,
)
from pipecat.serializers.base_serializer import FrameSerializer, FrameSerializerType


# Asterisk MEDIA_START reports `format` as the codec name Asterisk uses
# internally; Pipecat keys its decoders/encoders by a different convention.
# slin/slin* is handled separately because it carries a bitrate suffix.
_ASTERISK_FORMAT_TO_ENCODING = {
    "ulaw": "pcmu",
    "alaw": "pcma",
}


class AsteriskWsJSONFrameSerializer(FrameSerializer):
    """Serializer for Asterisk WebSocket channel frames (Asterisk 22.8+ JSON format).

    This serializer handles converting between Pipecat frames and Asterisk WebSocket
    channel using the JSON command/event format introduced in Asterisk 22.8.

    Control commands sent to Asterisk use JSON, e.g.:
        {"command": "HANGUP"}
        {"command": "FLUSH_MEDIA"}
        {"command": "START_MEDIA_BUFFERING"}

    Events received from Asterisk are JSON objects, e.g.:
        {"event": "MEDIA_START", "format": "ulaw", ...}
        {"event": "DTMF_END", "digit": "5", ...}

    Asterisk to pipecat:
        - MEDIA_START: detect encoding/sample-rate; forward as InputTransportMessageFrame.
        - DTMF_END: emit InputDTMFFrame.
        - MEDIA_XOFF / MEDIA_XON: log (flow control not yet implemented).
        - STATUS / MEDIA_BUFFERING_COMPLETED / MEDIA_MARK_PROCESSED / QUEUE_DRAINED: log.

    Pipecat to Asterisk:
        - EndFrame / CancelFrame  → {"command": "HANGUP"}
        - InterruptionFrame       → {"command": "FLUSH_MEDIA"}
        - First AudioRawFrame     → {"command": "START_MEDIA_BUFFERING"} then raw audio bytes
        - Subsequent AudioRawFrame → raw audio bytes
    """

    class InputParams(BaseModel):
        """Configuration parameters for AsteriskFrameSerializer.

        Parameters:
            asterisk_sample_rate: Sample rate used by Asterisk, defaults to 8000 Hz.
            encoding: Audio encoding (e.g., "pcmu", "pcma", "pcm16").
                      None means autodetect from Asterisk MEDIA_START event.
        """

        asterisk_sample_rate: int = 8000
        encoding: str = None

    def __init__(self, params: Optional[InputParams] = None):
        """Initialize the AsteriskFrameSerializer.

        Args:
            params: Configuration parameters.
        """
        self._input_resampler = create_stream_resampler()
        self._media_buffering_started = False
        self._output_resampler = create_stream_resampler()
        self._params = params or self.InputParams()
        self._pipeline_sample_rate = 0  # Will be populated during setup

        self._asterisk_event_handlers = {
            "MEDIA_START": self._handle_media_start,
            "MEDIA_XOFF": self._handle_media_xoff,
            "MEDIA_XON": self._handle_media_xon,
            "DTMF_END": self._handle_dtmf_end,
            "STATUS": self._handle_status,
            "MEDIA_BUFFERING_COMPLETED": self._handle_media_buffering_completed,
            "MEDIA_MARK_PROCESSED": self._handle_media_mark_processed,
            "QUEUE_DRAINED": self._handle_queue_drained,
        }

        async def raw_media_passthrough(data, in_sr, out_sr, resampler):
            """Pass through raw media without any conversion but resample if needed."""
            return await resampler.resample(data, in_sr, out_sr)

        self._encoders = {
            "pcmu": pcm_to_ulaw,
            "pcma": pcm_to_alaw,
            "pcm16": raw_media_passthrough,
        }

        self._decoders = {
            "pcmu": ulaw_to_pcm,
            "pcma": alaw_to_pcm,
            "pcm16": raw_media_passthrough,
        }

    # -------------------------------------------------------------------------
    # Asterisk event handlers
    # -------------------------------------------------------------------------

    def _handle_media_start(self, message: dict):
        """MEDIA_START event handler.

        First event received from Asterisk. Used to detect encoding/sample-rate
        when not explicitly configured. The full message is forwarded to the
        pipeline as an InputTransportMessageFrame so downstream processors can
        read channel variables or other metadata.

        JSON fields of interest:
          connection_id    – UUID set as MEDIA_WEBSOCKET_CONNECTION_ID channel var.
          channel          – Channel name on Asterisk.
          channel_id       – Unique channel ID.
          format           – Audio codec ("ulaw", "alaw", "slin16", …).
          optimal_frame_size – Optimal frame size in bytes (informational).
          ptime            – Packetization interval in ms (informational).
          channel_variables – Dict of dialplan channel variables (JSON-only field).

        Args:
            message: Parsed MEDIA_START JSON event from Asterisk.
        """
        logger.info(f"Received MEDIA_START event from Asterisk: {message}")
        logger.info(
            f"Optional frame size for TTS: {message.get('optimal_frame_size')} bytes, "
            f"ptime: {message.get('ptime')} ms, you might want to adjust your output "
            f"transport parameters accordingly."
        )
        if self._params.encoding is None:
            logger.info(
                "Encoding is not provided, detecting Asterisk audio encoding from MEDIA_START event..."
            )

            # Asterisk MEDIA_START reports format as "ulaw" / "alaw" / "slin"+bitrate;
            # _decoders is keyed by Pipecat's internal names ("pcmu"/"pcma"/"pcm16"),
            # so translate before lookup.
            asterisk_format = message.get("format", "").strip().lower()
            bitrate = ""
            if asterisk_format.startswith("slin"):
                # Asterisk slin formats: "slin", "slin8", "slin12", "slin16", … "slin192"
                bitrate = asterisk_format[len("slin"):]
                encoding = "pcm16"
            else:
                encoding = _ASTERISK_FORMAT_TO_ENCODING.get(asterisk_format, asterisk_format)

            if encoding in self._decoders:
                self._params.encoding = encoding
                logger.info(f"Detected Asterisk audio encoding: {self._params.encoding}")
                if encoding == "pcm16":
                    if bitrate:
                        self._params.asterisk_sample_rate = int(bitrate) * 1000
                    else:
                        # bare "slin" defaults to 8000 Hz in Asterisk
                        self._params.asterisk_sample_rate = 8000
                    logger.info(
                        f"Detected Asterisk audio format 'slin{bitrate}', "
                        f"setting asterisk_sample_rate to {self._params.asterisk_sample_rate}"
                    )
            else:
                raise ValueError(
                    f"Unsupported or missing audio encoding in Asterisk MEDIA_START event: {asterisk_format}"
                )
        return InputTransportMessageFrame(message=message)

    def _handle_media_xoff(self, message: dict):
        """MEDIA_XOFF event handler.

        Sent by Asterisk when the frame queue reaches the high-water mark (~900
        frames). The app should pause sending media; any further audio has a
        high probability of being dropped.

        Flow control is not yet implemented – we only log the event.

        Args:
            message: Parsed MEDIA_XOFF JSON event from Asterisk.
        """
        logger.error(
            f"Received MEDIA_XOFF event from Asterisk: {message}. "
            "Flow control is not implemented yet; subsequent audio frames may be dropped."
        )
        return None

    def _handle_media_xon(self, message: dict):
        """MEDIA_XON event handler.

        Sent by Asterisk when the frame queue drops below the low-water mark.
        The app may resume sending media.

        Args:
            message: Parsed MEDIA_XON JSON event from Asterisk.
        """
        logger.info(
            f"Received MEDIA_XON event from Asterisk: {message}. "
            "Asterisk audio buffer is ready to receive audio again."
        )
        return None

    def _handle_dtmf_end(self, message: dict) -> Optional[InputDTMFFrame]:
        """DTMF_END event handler.

        Converts a DTMF_END JSON event to an InputDTMFFrame.

        JSON fields:
          channel_id – Unique channel ID.
          digit      – The DTMF digit pressed ("0"-"9", "*", "#", "A"-"D").

        Args:
            message: Parsed DTMF_END JSON event from Asterisk.

        Returns:
            InputDTMFFrame for a valid digit, otherwise None.
        """
        digit = message.get("digit")
        if digit:
            logger.info(f"DTMF received: {digit}")
            try:
                return InputDTMFFrame(KeypadEntry(digit))
            except ValueError:
                logger.warning(f"Invalid DTMF digit received: {digit}")
                return None
        return None

    def _handle_status(self, message: dict):
        """STATUS event handler.

        Response to a GET_STATUS command. Contains queue depth and playback
        state information.

        JSON fields:
          channel_id   – Unique channel ID.
          queue_length – Current number of frames in the queue.
          xon_level    – Low-water mark threshold.
          xoff_level   – High-water mark threshold.
          queue_full   – Whether the queue has reached capacity.
          bulk_media   – Whether media buffering is enabled.
          media_paused – Whether media playback is paused.

        Args:
            message: Parsed STATUS JSON event from Asterisk.
        """
        logger.info(f"Received STATUS event from Asterisk: {message}")
        return None

    def _handle_media_buffering_completed(self, message: dict):
        """MEDIA_BUFFERING_COMPLETED event handler.

        Sent when all buffered media has been framed, timed, and passed to the
        Asterisk core. Optionally carries a correlation_id matching the
        STOP_MEDIA_BUFFERING command that triggered the flush.

        JSON fields:
          channel_id     – Unique channel ID.
          correlation_id – Optional UUID from the triggering STOP_MEDIA_BUFFERING.

        Args:
            message: Parsed MEDIA_BUFFERING_COMPLETED JSON event from Asterisk.
        """
        logger.info(f"Received MEDIA_BUFFERING_COMPLETED event from Asterisk: {message}")
        return None

    def _handle_media_mark_processed(self, message: dict):
        """MEDIA_MARK_PROCESSED event handler.

        Sent when a MARK_MEDIA marker reaches the front of the playback queue,
        allowing the app to synchronise application events with media playback.

        JSON fields:
          channel_id     – Unique channel ID.
          correlation_id – Optional UUID from the triggering MARK_MEDIA command.

        Args:
            message: Parsed MEDIA_MARK_PROCESSED JSON event from Asterisk.
        """
        logger.info(f"Received MEDIA_MARK_PROCESSED event from Asterisk: {message}")
        return None

    def _handle_queue_drained(self, message: dict):
        """QUEUE_DRAINED event handler.

        One-time notification that the last frame in the queue has been
        processed. Must be re-requested with REPORT_QUEUE_DRAINED if needed
        again.

        JSON fields:
          channel_id – Unique channel ID.

        Args:
            message: Parsed QUEUE_DRAINED JSON event from Asterisk.
        """
        logger.info(f"Received QUEUE_DRAINED event from Asterisk: {message}")
        return None

    # -------------------------------------------------------------------------
    # FrameSerializer interface
    # -------------------------------------------------------------------------

    @property
    def type(self) -> FrameSerializerType:
        """Get the serialization type supported by this serializer.

        Returns:
            Always returns FrameSerializerType.MIXED.
            Not used by the serializer WebSocket transport; defined for base
            class compatibility.
        """
        return FrameSerializerType.MIXED

    async def setup(self, frame: StartFrame):
        """Initialize the serializer with startup configuration.

        Sets the pipeline input sample rate used for resampling.

        Args:
            frame: StartFrame containing initialization parameters.
        """
        self._pipeline_sample_rate = frame.audio_in_sample_rate

    async def serialize(self, frame: Frame) -> str | bytes | None:
        """Convert a Pipecat frame to its Asterisk WebSocket representation.

        Control commands are serialized as JSON strings (text frames).
        Audio data is serialized as raw bytes (binary frames).

        Args:
            frame: The frame to serialize.

        Returns:
            - JSON string for control commands.
            - Tuple (JSON string, bytes) when START_MEDIA_BUFFERING must be
              sent before the first audio chunk.
            - Raw bytes for audio frames.
            - None if the frame type is not handled.
        """
        if isinstance(frame, AudioRawFrame):
            data = frame.audio
            encoding = self._params.encoding.strip().lower()

            try:
                encoder = self._encoders[encoding]
            except KeyError as e:
                raise ValueError(f"Unsupported encoding: {self._params.encoding}") from e

            serialized_data = await encoder(
                data,
                frame.sample_rate,
                self._params.asterisk_sample_rate,
                self._output_resampler,
            )

            if serialized_data is None or len(serialized_data) == 0:
                return None

            # Asterisk 22.8+ requires START_MEDIA_BUFFERING (JSON command) before
            # the first audio frame so Asterisk handles framing/timing for us.
            if not self._media_buffering_started:
                self._media_buffering_started = True
                command = json.dumps({"command": "START_MEDIA_BUFFERING"})
                return command, serialized_data

            return serialized_data

        elif isinstance(frame, InterruptionFrame):
            return json.dumps({"command": "FLUSH_MEDIA"})

        elif isinstance(frame, (EndFrame, CancelFrame)):
            return json.dumps({"command": "HANGUP"})

        return None

    async def deserialize(self, data: str | bytes) -> Frame | None:
        """Convert data received from Asterisk's WebSocket channel to a frame.

        Binary frames contain raw audio. Text frames are JSON event objects.

        Args:
            data: Raw bytes (audio) or JSON string (event) from Asterisk.

        Returns:
            Reconstructed Frame object, or None if not handled.
        """
        if isinstance(data, bytes):
            try:
                decoder = self._decoders[self._params.encoding.strip().lower()]
            except KeyError as e:
                raise ValueError(f"Unsupported encoding: {self._params.encoding}") from e

            deserialized_data = await decoder(
                data,
                self._params.asterisk_sample_rate,
                self._pipeline_sample_rate,
                self._input_resampler,
            )

            if deserialized_data is None or len(deserialized_data) == 0:
                return None

            return InputAudioRawFrame(
                audio=deserialized_data,
                num_channels=1,
                sample_rate=self._pipeline_sample_rate,
            )

        elif isinstance(data, str):
            try:
                message = json.loads(data)
            except json.JSONDecodeError:
                logger.warning(f"Received non-JSON text message from Asterisk: {data!r}")
                return None

            event_type = message.get("event")
            if not event_type:
                logger.warning(f"Received JSON message without 'event' field from Asterisk: {message}")
                return None

            handler = self._asterisk_event_handlers.get(event_type)
            if handler:
                return handler(message)

            logger.debug(f"No handler for Asterisk event type '{event_type}': {message}")
            return None