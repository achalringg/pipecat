#
# Copyright (c) 2024–2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""OpenAI GPT-Live (alpha) LLM service.

GPT-Live is OpenAI's full-duplex voice model family (slug ``gpt-live-1-*``). It
is a DIFFERENT API surface from the classic Realtime API:

- Namespace ``/v1/live`` (not ``/v1/realtime``); model is selected in the URL
  query string on the WebSocket.
- Required header ``OpenAI-Alpha: quicksilver=v2``.
- Full-duplex: the model listens and speaks continuously. There is no
  ``response.create`` request/response cycle.
- Different event schema: first lifecycle event is ``session.started``; audio in
  is ``input_audio.append``; audio out is ``output_audio.delta`` (no
  ``output_audio.done``); transcripts are ``input_transcript.added`` /
  ``output_transcript.added`` with heuristic ``turn.*`` projections; tools/
  deeper reasoning run through a ``delegation`` mechanism.

This service implements the conversational core (audio in/out + transcripts +
client delegation + graceful close). Tool-calling via Responses delegation is
not implemented yet — if tools are supplied we log a warning and keep the model
in client-delegation mode.

Alpha snapshots are region-pinned like the other alpha realtime models: for the
"Ringg AI US East Region" project key, the WebSocket host must be
``wss://us.api.openai.com/v1/live`` (see the openai-realtime-alpha-regional-host
notes). Pass ``base_url`` accordingly.
"""

import asyncio
import base64
import json
import uuid
from typing import Optional

from loguru import logger

from pipecat.frames.frames import (
    BotStoppedSpeakingFrame,
    CancelFrame,
    EndFrame,
    ErrorFrame,
    Frame,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    InterruptionFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMMessagesAppendFrame,
    LLMTextFrame,
    StartFrame,
    TranscriptionFrame,
    TTSAudioRawFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
    TTSTextFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from pipecat.processors.aggregators.llm_response import (
    LLMAssistantAggregatorParams,
    LLMUserAggregatorParams,
)
from pipecat.processors.aggregators.openai_llm_context import (
    OpenAILLMContext,
    OpenAILLMContextFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.llm_service import FunctionCallFromLLM, LLMService
from pipecat.services.openai.llm import OpenAIContextAggregatorPair
from pipecat.services.openai.realtime.context import (
    OpenAIRealtimeAssistantContextAggregator,
    OpenAIRealtimeLLMContext,
    OpenAIRealtimeUserContextAggregator,
)
from pipecat.services.openai.realtime.frames import RealtimeFunctionCallResultFrame
from pipecat.utils.time import time_now_iso8601

try:
    from websockets.asyncio.client import connect as websocket_connect
except ModuleNotFoundError as e:
    logger.error(f"Exception: {e}")
    logger.error("In order to use OpenAI, you need to `pip install pipecat-ai[openai]`.")
    raise Exception(f"Missing module: {e}")


# GPT-Live PCM is locked to 24 kHz mono signed 16-bit little-endian.
LIVE_SAMPLE_RATE = 24000
LIVE_ALPHA_HEADER = "quicksilver=v2"


class OpenAILiveLLMService(LLMService):
    """OpenAI GPT-Live full-duplex voice LLM service (alpha ``/v1/live`` API).

    Consumes raw input audio and emits raw output audio directly, replacing the
    STT and TTS stages of the pipeline (same pipeline role as the Realtime and
    Gemini Live services).
    """

    def __init__(
        self,
        *,
        api_key: str,
        model: str = "gpt-live-1-boulder-alpha",
        base_url: str = "wss://api.openai.com/v1/live",
        instructions: Optional[str] = None,
        voice: Optional[str] = None,
        greeting: Optional[str] = None,
        tools: Optional[list] = None,
        delegation_model: str = "gpt-5.6-luna",
        delegation_instructions: Optional[str] = None,
        send_transcription_frames: bool = True,
        **kwargs,
    ):
        """Initialize the GPT-Live LLM service.

        Args:
            api_key: OpenAI project API key (used as a Bearer token).
            model: GPT-Live model slug. Selected via the URL query string.
            base_url: WebSocket base URL for the ``/v1/live`` API. For a
                region-pinned project key this must be the regional host
                (e.g. ``wss://us.api.openai.com/v1/live``).
            instructions: System instructions. Immutable after session start.
            voice: Output voice (e.g. "marin"). Defaults server-side to "marin".
                Immutable after session start.
            greeting: If set, the bot greets first with this message. GPT-Live is
                full-duplex with no ``response.create``, and instructions are
                immutable after start, so the greeting directive is baked into
                the initial instructions and a short silence burst is streamed on
                ``session.started`` to kick the model into speaking (it stays
                silent until it receives input audio).
            tools: Function tools in GPT-Live/Responses format
                (``{"type": "function", "name", "description", "parameters"}``).
                When provided, the session uses Responses delegation so the model
                can call these tools; results round-trip back via
                ``delegation.function_call_output.create``.
            delegation_model: Responses model the live model delegates tool/
                reasoning work to (e.g. "gpt-5.6-luna"). Only used when tools are
                set. This model is billed at standard Responses prices (the
                gpt-live audio itself is free under the alpha).
            delegation_instructions: Optional instructions for the delegated
                Responses model.
            send_transcription_frames: Whether to emit transcription frames.
            **kwargs: Additional arguments passed to the parent LLMService.
        """
        # Model is passed on the URL; the base LLMService just needs a base_url.
        full_url = f"{base_url}?model={model}"
        super().__init__(base_url=full_url, **kwargs)

        self.api_key = api_key
        self.base_url = full_url
        self.set_model_name(model)

        self._voice = voice
        self._greeting = greeting
        # Bake the greeting directive into the (immutable) session instructions.
        if greeting:
            directive = (
                f'\n\nBegin the call immediately by greeting the user with this '
                f'exact message: "{greeting}". Do not wait for the user to speak first.'
            )
            self._instructions = (instructions or "") + directive
        else:
            self._instructions = instructions
        self._tools = tools or []
        self._delegation_model = delegation_model
        self._delegation_instructions = delegation_instructions
        self._send_transcription_frames = send_transcription_frames

        self._websocket = None
        self._receive_task = None
        self._context = None
        self._disconnecting = False
        self._session_ready = False

        # Full-duplex output has no explicit "done" event; we bracket assistant
        # audio/text ourselves so the output transport and assistant aggregator
        # see clean TTS/LLM-response boundaries.
        self._bot_speaking = False
        self._assistant_response_open = False

        # Greeting priming: GPT-Live only starts producing once it receives input
        # audio, so on session start we stream a short silence burst to trigger
        # the baked-in greeting. Cancelled as soon as real user audio arrives.
        self._greeting_prime_task = None
        self._received_user_audio = False

        # GPT-Live expects 24 kHz PCM; transports usually feed 16 kHz.
        self._input_resampler = None

    def can_generate_metrics(self) -> bool:
        """Whether the service can generate usage metrics."""
        return True

    #
    # standard AIService frame handling
    #

    async def start(self, frame: StartFrame):
        """Start the service and open the WebSocket."""
        await super().start(frame)
        await self._connect()

    async def stop(self, frame: EndFrame):
        """Stop the service and close the session/WebSocket."""
        await super().stop(frame)
        await self._disconnect()

    async def cancel(self, frame: CancelFrame):
        """Cancel the service and close the session/WebSocket."""
        await super().cancel(frame)
        await self._disconnect()

    #
    # frame processing
    #

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        """Process incoming pipeline frames."""
        await super().process_frame(frame, direction)

        if isinstance(frame, OpenAILLMContextFrame):
            # Keep a reference for context aggregation, but GPT-Live is
            # full-duplex — we never issue a response.create.
            context = OpenAIRealtimeLLMContext.upgrade_to_realtime(frame.context)
            if not self._context:
                self._context = context
        elif isinstance(frame, InputAudioRawFrame):
            await self._send_user_audio(frame)
        elif isinstance(frame, InterruptionFrame):
            await self._handle_interruption()
        elif isinstance(frame, UserStartedSpeakingFrame):
            # Barge-in: full-duplex model yields on its own; flush our output.
            await self._handle_interruption()
        elif isinstance(frame, (UserStoppedSpeakingFrame, BotStoppedSpeakingFrame)):
            pass
        elif isinstance(frame, LLMMessagesAppendFrame):
            await self._handle_messages_append(frame)
        elif isinstance(frame, RealtimeFunctionCallResultFrame):
            # A registered tool finished; return its output to the delegated
            # Responses lifecycle. The reused assistant aggregator emits this
            # upstream after run_function_calls resolves.
            await self._send_function_call_output(frame.result_frame)

        await self.push_frame(frame, direction)

    def _build_delegation(self) -> dict:
        """Build the session ``delegation`` object.

        With tools, use Responses delegation so the model can call them; hosted
        tools run server-side and client-actionable function calls come back to
        us. Without tools, use client delegation (the default).
        """
        if not self._tools:
            return {"type": "client"}
        responses: dict = {
            "model": self._delegation_model,
            "tools": self._tools,
            "tool_choice": "auto",
            "parallel_tool_calls": True,
        }
        if self._delegation_instructions:
            responses["instructions"] = self._delegation_instructions
        return {"type": "responses", "responses": responses}

    async def _send_function_call_output(self, result_frame):
        """Send a tool result back to the delegated Responses lifecycle."""
        output = result_frame.result
        if not isinstance(output, str):
            output = json.dumps(output)
        await self._ws_send(
            {
                "type": "delegation.function_call_output.create",
                "event_id": f"fco_{uuid.uuid4().hex[:12]}",
                "item": {
                    "type": "function_call_output",
                    "call_id": result_frame.tool_call_id,
                    "output": output,
                },
            }
        )

    async def _handle_interruption(self):
        if self._bot_speaking:
            await self.push_frame(TTSStoppedFrame())
            self._bot_speaking = False
        if self._assistant_response_open:
            await self.push_frame(LLMFullResponseEndFrame())
            self._assistant_response_open = False
        await self.stop_all_metrics()

    async def _handle_messages_append(self, frame: LLMMessagesAppendFrame):
        """Forward appended messages (intro cue, idle warnings) as session context.

        GPT-Live accepts general text context via ``session.context.append``
        (one input_text part, <=500 tokens). We map the concatenated text of the
        appended messages into a single context append so the model incorporates
        it into the live conversation.
        """
        if not self._session_ready:
            return
        texts = []
        for msg in frame.messages or []:
            content = msg.get("content") if isinstance(msg, dict) else None
            if isinstance(content, str) and content.strip():
                texts.append(content.strip())
            elif isinstance(content, list):
                for part in content:
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        texts.append(part["text"].strip())
        text = " ".join(t for t in texts if t)
        if not text:
            return
        await self._ws_send(
            {
                "type": "session.context.append",
                "event_id": f"ctx_{uuid.uuid4().hex[:12]}",
                "content": [{"type": "input_text", "text": text}],
            }
        )

    #
    # websocket communication
    #

    async def _connect(self):
        try:
            if self._websocket:
                return
            self._websocket = await websocket_connect(
                uri=self.base_url,
                additional_headers={
                    "Authorization": f"Bearer {self.api_key}",
                    "OpenAI-Alpha": LIVE_ALPHA_HEADER,
                },
            )
            # Per the guide: supply configuration as the FIRST event, then wait
            # for session.started. Model is NOT repeated here (it's in the URL).
            session: dict = {"delegation": self._build_delegation()}
            if self._instructions:
                session["instructions"] = self._instructions
            if self._voice:
                session["audio"] = {"output": {"voice": self._voice}}
            await self._ws_send(
                {
                    "type": "session.update",
                    "event_id": "session_init",
                    "session": session,
                }
            )
            self._receive_task = self.create_task(self._receive_task_handler())
        except Exception as e:
            logger.error(f"{self} initialization error: {e}")
            self._websocket = None

    async def _disconnect(self):
        try:
            self._disconnecting = True
            self._session_ready = False
            await self.stop_all_metrics()
            if self._greeting_prime_task:
                await self.cancel_task(self._greeting_prime_task, timeout=0.5)
                self._greeting_prime_task = None
            if self._websocket:
                # Graceful close: ask the session to stop, then close the socket.
                try:
                    await self._ws_send(
                        {"type": "session.close", "event_id": f"close_{uuid.uuid4().hex[:8]}"}
                    )
                except Exception:
                    pass
                await self._websocket.close()
                self._websocket = None
            if self._receive_task:
                await self.cancel_task(self._receive_task, timeout=1.0)
                self._receive_task = None
            self._disconnecting = False
        except Exception as e:
            logger.error(f"{self} error disconnecting: {e}")

    async def _ws_send(self, message: dict):
        try:
            if self._websocket:
                await self._websocket.send(json.dumps(message))
        except Exception as e:
            if self._disconnecting:
                return
            logger.error(f"{self} error sending message to websocket: {e}")
            await self.push_error(ErrorFrame(error=f"Error sending client event: {e}", fatal=True))

    async def _prime_greeting(self):
        """Stream a short silence burst to trigger the baked-in greeting.

        GPT-Live stays silent until it receives input audio; a brief burst of
        24 kHz silence at session start makes it deliver the greeting without
        waiting on the transport's first mic frames. Stops early once real user
        audio starts (so we don't fight the mic).
        """
        try:
            silence = b"\x00\x00" * int(LIVE_SAMPLE_RATE * 0.02)  # 20 ms
            payload = base64.b64encode(silence).decode("utf-8")
            # ~1s of priming silence, aborted as soon as real audio arrives.
            for _ in range(50):
                if self._received_user_audio or not self._websocket:
                    return
                await self._ws_send({"type": "input_audio.append", "audio": payload})
                await asyncio.sleep(0.02)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.debug(f"{self} greeting prime ended: {e}")

    async def _send_user_audio(self, frame: InputAudioRawFrame):
        if not self._received_user_audio:
            self._received_user_audio = True
        audio_bytes = frame.audio
        frame_rate = getattr(frame, "sample_rate", None)
        if frame_rate and frame_rate != LIVE_SAMPLE_RATE:
            if self._input_resampler is None:
                from pipecat.audio.utils import create_stream_resampler

                self._input_resampler = create_stream_resampler()
            audio_bytes = await self._input_resampler.resample(
                audio_bytes, frame_rate, LIVE_SAMPLE_RATE
            )
        # Streaming resamplers buffer internally and may emit zero bytes on the
        # first few chunks. Drop empty sends. Also skip before the session is
        # ready — the server rejects audio prior to session.started.
        if not audio_bytes or not self._session_ready:
            return
        payload = base64.b64encode(audio_bytes).decode("utf-8")
        await self._ws_send({"type": "input_audio.append", "audio": payload})

    #
    # inbound server event handling
    #

    async def _receive_task_handler(self):
        async for message in self._websocket:
            try:
                evt = json.loads(message)
            except Exception as e:
                logger.warning(f"{self} failed to parse server message: {e}")
                continue
            await self._handle_server_event(evt)

    async def _handle_server_event(self, evt: dict):
        etype = evt.get("type", "")

        if etype == "session.started":
            self._session_ready = True
            logger.debug(f"{self} session.started: {evt.get('session', {}).get('id')}")
            if self._greeting and not self._received_user_audio:
                self._greeting_prime_task = self.create_task(self._prime_greeting())
        elif etype == "session.updated":
            pass
        elif etype == "output_audio.delta":
            await self._handle_output_audio_delta(evt)
        elif etype == "input_transcript.added":
            await self._handle_input_transcript_added(evt)
        elif etype == "output_transcript.added":
            await self._handle_output_transcript_added(evt)
        elif etype == "turn.created":
            await self._handle_turn_created(evt)
        elif etype == "turn.delta":
            pass
        elif etype == "turn.done":
            await self._handle_turn_done(evt)
        elif etype == "delegation.created":
            await self._handle_delegation_created(evt)
        elif etype == "response.output_item.done":
            await self._handle_response_output_item_done(evt)
        elif etype == "delegation.function_call_output.created":
            # Ack that our tool output was accepted (not that the Responses
            # delegation finished). Nothing else to do.
            pass
        elif etype.startswith("response."):
            # Other Responses lifecycle events (response.created/completed/
            # output_text.delta/...). Delegated output text/audio is injected
            # into the Live stream and surfaces via output_audio.delta /
            # output_transcript.added, so we don't render it here.
            pass
        elif etype in ("session.context.appended", "delegation.context.appended"):
            pass
        elif etype == "session.usage.updated":
            pass
        elif etype == "session.closed":
            logger.debug(f"{self} session.closed: {evt.get('reason')}")
        elif etype == "error":
            await self._handle_error(evt)

    async def _handle_output_audio_delta(self, evt: dict):
        await self.stop_ttfb_metrics()
        b64 = evt.get("audio")
        if not b64:
            return
        if not self._bot_speaking:
            self._bot_speaking = True
            await self.push_frame(TTSStartedFrame())
        audio = base64.b64decode(b64)
        await self.push_frame(
            TTSAudioRawFrame(audio=audio, sample_rate=LIVE_SAMPLE_RATE, num_channels=1)
        )

    async def _handle_input_transcript_added(self, evt: dict):
        if not self._send_transcription_frames:
            return
        text = (evt.get("item") or {}).get("text", "")
        if not text:
            return
        # Push UPSTREAM: realtime pipelines place the user transcript/aggregator
        # upstream of the LLM (the LLM consumes audio and produces transcripts).
        await self.push_frame(
            InterimTranscriptionFrame(text, "", time_now_iso8601(), result=evt),
            FrameDirection.UPSTREAM,
        )

    async def _handle_output_transcript_added(self, evt: dict):
        text = (evt.get("item") or {}).get("text", "")
        if not text:
            return
        if not self._assistant_response_open:
            self._assistant_response_open = True
            await self.push_frame(LLMFullResponseStartFrame())
        # Feed the assistant aggregator (LLMTextFrame) and the transcript/UI
        # bridge (TTSTextFrame).
        await self.push_frame(LLMTextFrame(text))
        await self.push_frame(TTSTextFrame(text))

    async def _handle_turn_created(self, evt: dict):
        pass

    async def _handle_turn_done(self, evt: dict):
        turn = evt.get("turn") or {}
        role = turn.get("role")
        if role == "user":
            transcript = turn.get("transcript", "")
            if self._send_transcription_frames and transcript:
                await self.push_frame(
                    TranscriptionFrame(transcript, "", time_now_iso8601(), result=evt),
                    FrameDirection.UPSTREAM,
                )
        elif role == "assistant":
            # Close the assistant response/TTS brackets opened by transcript/audio.
            if self._assistant_response_open:
                await self.push_frame(LLMFullResponseEndFrame())
                self._assistant_response_open = False
            if self._bot_speaking:
                await self.push_frame(TTSStoppedFrame())
                self._bot_speaking = False
            await self.stop_processing_metrics()

    async def _handle_delegation_created(self, evt: dict):
        item = evt.get("item") or {}
        target = item.get("target")
        if target == "responses":
            # Responses delegation: the Responses lifecycle drives it; any tool
            # calls arrive as response.function_call_arguments.done. Nothing to
            # do on creation.
            logger.debug(f"{self} delegation.created (responses) item_id={item.get('id')}")
            return
        # Client delegation: the model hands a unit of text work to us. We only
        # use client delegation when NO tools are configured, so there's no
        # handler to satisfy it — log it.
        logger.warning(
            f"{self} received client delegation.created — no client-delegation "
            f"handler configured; request will not be answered. item_id={item.get('id')}"
        )

    async def _handle_response_output_item_done(self, evt: dict):
        """Run a delegated tool call once its output item is complete.

        NOTE: unlike the guide's sample, the live
        ``response.function_call_arguments.done`` event does NOT carry ``name``
        or ``call_id`` — only ``item_id`` + ``arguments``. The complete item
        (id, call_id, name, arguments, status) arrives on
        ``response.output_item.done``, so we execute from there.
        """
        item = evt.get("item") or {}
        if item.get("type") != "function_call":
            return
        name = item.get("name")
        call_id = item.get("call_id")
        raw_args = item.get("arguments") or "{}"
        try:
            args = json.loads(raw_args)
        except Exception as e:
            logger.error(f"{self} failed to parse function args for {name}: {e}")
            return
        if not (name and call_id):
            logger.warning(f"{self} function_call item missing name/call_id: {item}")
            return
        if not self._context:
            logger.warning(f"{self} function call {name} with no context yet; skipping")
            return
        function_calls = [
            FunctionCallFromLLM(
                context=self._context,
                tool_call_id=call_id,
                function_name=name,
                arguments=args,
            )
        ]
        await self.run_function_calls(function_calls)

    async def _handle_error(self, evt: dict):
        err = evt.get("error") or {}
        # session.close on an already-closing session, etc., are benign.
        await self.push_error(
            ErrorFrame(error=f"GPT-Live error: {json.dumps(err)}", fatal=True)
        )

    #
    # context aggregation (reuse the Realtime aggregators)
    #

    def create_context_aggregator(
        self,
        context: OpenAILLMContext,
        *,
        user_params: LLMUserAggregatorParams = LLMUserAggregatorParams(),
        assistant_params: LLMAssistantAggregatorParams = LLMAssistantAggregatorParams(),
    ) -> OpenAIContextAggregatorPair:
        """Create user/assistant context aggregators for GPT-Live.

        Reuses the Realtime aggregators — the context shape (OpenAILLMContext
        upgraded to realtime) is compatible.
        """
        context.set_llm_adapter(self.get_llm_adapter())
        OpenAIRealtimeLLMContext.upgrade_to_realtime(context)
        user = OpenAIRealtimeUserContextAggregator(context, params=user_params)
        assistant_params.expect_stripped_words = False
        assistant = OpenAIRealtimeAssistantContextAggregator(context, params=assistant_params)
        return OpenAIContextAggregatorPair(_user=user, _assistant=assistant)
