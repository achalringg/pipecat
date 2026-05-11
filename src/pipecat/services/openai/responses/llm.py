#
# Copyright (c) 2024-2026, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""OpenAI Responses API LLM service implementations (WebSocket and HTTP)."""

import asyncio
import hashlib
import json
import os
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Mapping, Optional

import httpx
from loguru import logger
from openai import NOT_GIVEN, APITimeoutError, AsyncOpenAI, DefaultAsyncHttpxClient
from openai.types.responses import (
    ResponseCompletedEvent,
    ResponseFunctionCallArgumentsDeltaEvent,
    ResponseFunctionCallArgumentsDoneEvent,
    ResponseFunctionToolCall,
    ResponseOutputItemAddedEvent,
    ResponseOutputItemDoneEvent,
    ResponseTextDeltaEvent,
)
from pydantic import BaseModel, Field

from pipecat.adapters.services.open_ai_responses_adapter import (
    OpenAIResponsesLLMAdapter,
    OpenAIResponsesLLMInvocationParams,
)
from pipecat.frames.frames import (
    ErrorFrame,
    Frame,
    LLMContextFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMUpdateSettingsFrame,
    WarmupLLMFrame,
)
from pipecat.metrics.metrics import LLMTokenUsage
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response import (
    LLMAssistantAggregatorParams,
    LLMUserAggregatorParams,
)
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.llm_service import (
    FunctionCallFromLLM,
    LLMService,
    WebsocketLLMService,
    WebsocketReconnectedError,
)
from pipecat.utils.tracing.service_decorators import traced_llm

try:
    from websockets.asyncio.client import connect as websocket_connect
    from websockets.exceptions import ConnectionClosed
except ModuleNotFoundError as e:
    logger.error(f"Exception: {e}")
    logger.error("In order to use OpenAI, you need to `pip install pipecat-ai[openai]`.")
    raise Exception(f"Missing module: {e}")


class _RetryableError(Exception):
    """Base for errors that should trigger a retry."""


class _PreviousResponseNotFoundError(_RetryableError):
    """Server could not find the previous response on this connection."""


class _ConnectionLimitReachedError(_RetryableError):
    """Server-side WebSocket connection lifetime limit was reached."""


class OpenAIResponsesInputParams(BaseModel):
    """Input parameters for OpenAI Responses API model configuration."""

    temperature: Optional[float] = Field(default=None, ge=0.0, le=2.0)
    top_p: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    max_completion_tokens: Optional[int] = Field(default=None, ge=1)
    frequency_penalty: Optional[float] = Field(default=None, ge=-2.0, le=2.0)
    presence_penalty: Optional[float] = Field(default=None, ge=-2.0, le=2.0)
    seed: Optional[int] = Field(default=None, ge=0)
    extra: Optional[Dict[str, Any]] = Field(default_factory=dict)


class _BaseOpenAIResponsesLLMService(LLMService):
    """Shared base for OpenAI Responses HTTP and WebSocket services."""

    InputParams = OpenAIResponsesInputParams
    adapter_class = OpenAIResponsesLLMAdapter

    def __init__(
        self,
        *,
        model: str = "gpt-4.1",
        api_key=None,
        base_url=None,
        organization=None,
        project=None,
        default_headers: Optional[Mapping[str, str]] = None,
        system_instruction: Optional[str] = None,
        service_tier: Optional[str] = None,
        params: Optional[OpenAIResponsesInputParams] = None,
        retry_timeout_secs: Optional[float] = 5.0,
        retry_on_timeout: Optional[bool] = False,
        enable_warmup: bool = False,
        warmup_max_tokens: int = 16,
        **kwargs,
    ):
        super().__init__(**kwargs)

        params = params or self.InputParams()

        self._settings = {
            "temperature": params.temperature,
            "top_p": params.top_p,
            "max_completion_tokens": params.max_completion_tokens,
            "frequency_penalty": params.frequency_penalty,
            "presence_penalty": params.presence_penalty,
            "seed": params.seed,
            "extra": params.extra if isinstance(params.extra, dict) else {},
        }
        self._system_instruction = system_instruction
        self._service_tier = service_tier
        self._retry_timeout_secs = retry_timeout_secs
        self._retry_on_timeout = retry_on_timeout
        self._enable_warmup = enable_warmup
        self._warmup_max_tokens = warmup_max_tokens
        self._api_key = api_key or os.getenv("OPENAI_API_KEY")

        self._full_model_name = None
        self.set_model_name(model)
        self._client = self._create_client(
            api_key=api_key,
            base_url=base_url,
            organization=organization,
            project=project,
            default_headers=default_headers,
        )

        if self._system_instruction:
            logger.debug(f"{self}: Using system instruction: {self._system_instruction}")

    def _create_client(
        self,
        api_key=None,
        base_url=None,
        organization=None,
        project=None,
        default_headers=None,
    ) -> AsyncOpenAI:
        return AsyncOpenAI(
            api_key=api_key,
            base_url=base_url,
            organization=organization,
            project=project,
            http_client=DefaultAsyncHttpxClient(
                limits=httpx.Limits(
                    max_keepalive_connections=100,
                    max_connections=1000,
                    keepalive_expiry=None,
                )
            ),
            default_headers=default_headers,
        )

    def create_context_aggregator(
        self,
        context: LLMContext,
        *,
        user_params: LLMUserAggregatorParams = LLMUserAggregatorParams(),
        assistant_params: LLMAssistantAggregatorParams = LLMAssistantAggregatorParams(),
    ) -> LLMContextAggregatorPair:
        return LLMContextAggregatorPair(
            context,
            user_params=user_params,
            assistant_params=assistant_params,
        )

    def can_generate_metrics(self) -> bool:
        return True

    async def _update_settings(self, settings: Mapping[str, Any]):
        for key, value in settings.items():
            if key in self._settings:
                logger.info(f"{self}: Updating setting {key} to: [{value}]")
                self._settings[key] = value
            elif key == "system_instruction":
                logger.info(f"{self}: Updating setting {key} to: [{value}]")
                self._system_instruction = value
            elif key == "model":
                logger.info(f"{self}: Updating setting {key} to: [{value}]")
                self.set_model_name(value)
            else:
                logger.warning(f"{self}: Unknown setting {key}, ignoring")

    def _build_response_params(self, invocation_params: OpenAIResponsesLLMInvocationParams) -> dict:
        params: Dict[str, Any] = {
            "model": self.model_name,
            "stream": True,
            "store": False,
            "input": invocation_params["input"],
        }

        if "instructions" in invocation_params:
            params["instructions"] = invocation_params["instructions"]

        temperature = self._settings.get("temperature")
        if isinstance(temperature, (int, float)):
            params["temperature"] = temperature

        top_p = self._settings.get("top_p")
        if isinstance(top_p, (int, float)):
            params["top_p"] = top_p

        max_completion_tokens = self._settings.get("max_completion_tokens")
        if isinstance(max_completion_tokens, int):
            params["max_output_tokens"] = max_completion_tokens

        frequency_penalty = self._settings.get("frequency_penalty")
        if isinstance(frequency_penalty, (int, float)):
            params["frequency_penalty"] = frequency_penalty

        presence_penalty = self._settings.get("presence_penalty")
        if isinstance(presence_penalty, (int, float)):
            params["presence_penalty"] = presence_penalty

        seed = self._settings.get("seed")
        if isinstance(seed, int):
            params["seed"] = seed

        if self._service_tier is not None:
            params["service_tier"] = self._service_tier

        tools = invocation_params.get("tools")
        if tools is not None and not isinstance(tools, type(NOT_GIVEN)):
            params["tools"] = tools

        tool_choice = invocation_params.get("tool_choice")
        if tool_choice is not None and not isinstance(tool_choice, type(NOT_GIVEN)):
            params["tool_choice"] = tool_choice

        extra = self._settings.get("extra", {})
        if extra:
            params.update(extra)

        return params

    async def run_inference(
        self,
        context: LLMContext,
        max_tokens: Optional[int] = None,
        system_instruction: Optional[str] = None,
    ) -> Optional[str]:
        adapter: OpenAIResponsesLLMAdapter = self.get_llm_adapter()
        effective_instruction = system_instruction or self._system_instruction
        invocation_params = adapter.get_llm_invocation_params(
            context, system_instruction=effective_instruction
        )

        params = self._build_response_params(invocation_params)
        params["stream"] = False

        if max_tokens is not None:
            params["max_output_tokens"] = max_tokens

        response = await self._client.responses.create(**params)
        return response.output_text

    async def _handle_warmup_frame(self, frame: WarmupLLMFrame):
        if not self._enable_warmup:
            self.logger.debug("LLM warmup is disabled, skipping")
            return

        try:
            adapter: OpenAIResponsesLLMAdapter = self.get_llm_adapter()
            warmup_context = LLMContext(messages=frame.messages)
            invocation_params = adapter.get_llm_invocation_params(
                warmup_context, system_instruction=self._system_instruction
            )

            warmup_params: Dict[str, Any] = {
                "model": self.model_name,
                "input": invocation_params["input"],
                "stream": False,
                "store": False,
                "max_output_tokens": self._warmup_max_tokens,
            }

            if "instructions" in invocation_params:
                warmup_params["instructions"] = invocation_params["instructions"]

            await self._client.responses.create(**warmup_params)
            self.logger.info("LLM cache warmed successfully via Responses API")
        except Exception as e:
            self.logger.error(f"Failed to warm LLM cache: {e}")

    def _process_function_calls(
        self,
        context: LLMContext,
        function_calls: Dict[str, Dict[str, str]],
    ) -> List[FunctionCallFromLLM]:
        fc_list: List[FunctionCallFromLLM] = []
        for _, fc in function_calls.items():
            try:
                arguments = json.loads(fc["arguments"]) if fc["arguments"] else {}
            except json.JSONDecodeError:
                logger.warning(
                    f"{self}: Failed to parse function call arguments: {fc['arguments']}"
                )
                arguments = {}

            fc_list.append(
                FunctionCallFromLLM(
                    context=context,
                    tool_call_id=fc["call_id"],
                    function_name=fc["name"],
                    arguments=arguments,
                )
            )
        return fc_list


class OpenAIResponsesWebsocketLLMService(WebsocketLLMService, _BaseOpenAIResponsesLLMService):
    """OpenAI Responses service using WebSocket transport."""

    InputParams = OpenAIResponsesInputParams

    def __init__(
        self,
        *,
        ws_url: str = "wss://api.openai.com/v1/responses",
        reconnect_on_error: bool = True,
        **kwargs,
    ):
        _BaseOpenAIResponsesLLMService.__init__(self, **kwargs)
        WebsocketLLMService.__init__(self, reconnect_on_error=reconnect_on_error)

        self._ws_url = ws_url
        self._previous_response_id: Optional[str] = None
        self._previous_input_hash: Optional[str] = None
        self._previous_input_length: Optional[int] = None
        self._previous_response_output: Optional[list] = None
        self._current_response_id: Optional[str] = None
        self._cancel_pending_response = False
        self._needs_drain = False
        # Azure gpt-4.1 sometimes emits multiple `message` output items per
        # response; we only stream the first one to avoid concatenated paraphrases.
        self._first_streamed_item_id: Optional[str] = None

    async def _connect_websocket(self):
        try:
            if self._websocket:
                return

            self._websocket = await websocket_connect(
                uri=self._ws_url,
                additional_headers={"Authorization": f"Bearer {self._api_key}"},
            )
        except Exception as e:
            self._websocket = None
            await self.push_error(ErrorFrame(error=f"Error connecting to WebSocket: {e}"))

    async def _disconnect_websocket(self):
        try:
            await self.stop_all_metrics()
            if self._websocket:
                await self._websocket.close()
        except Exception as e:
            await self.push_error(ErrorFrame(error=f"Error disconnecting from WebSocket: {e}"))
        finally:
            self._websocket = None
            self._clear_previous_response_state()
            self._clear_cancellation_state()

    @staticmethod
    def _hash_input_items(items: list) -> str:
        return hashlib.sha256(json.dumps(items, sort_keys=True).encode()).hexdigest()

    def _apply_previous_response_optimization(self, params: dict, full_input: list) -> dict:
        if self._previous_response_id is None:
            logger.debug(f"{self}: Sending full context ({len(full_input)} items)")
            return params

        if (
            self._previous_input_length is None
            or self._previous_input_hash is None
            or len(full_input) <= self._previous_input_length
        ):
            logger.debug(f"{self}: Sending full context ({len(full_input)} items)")
            return params

        prefix = full_input[: self._previous_input_length]
        prefix_hash = self._hash_input_items(prefix)
        if prefix_hash != self._previous_input_hash:
            logger.debug(f"{self}: Sending full context ({len(full_input)} items)")
            return params

        items_after_prefix = full_input[self._previous_input_length :]
        response_output = self._previous_response_output or []

        if not self._starts_with_response_output(items_after_prefix, response_output):
            logger.debug(f"{self}: Sending full context ({len(full_input)} items)")
            return params

        params["input"] = items_after_prefix[len(response_output) :]
        params["previous_response_id"] = self._previous_response_id
        logger.debug(
            f"{self}: Sending incremental context via previous_response_id "
            f"({len(params['input'])} new items)"
        )
        return params

    @staticmethod
    def _starts_with_response_output(items: list, response_output: list) -> bool:
        if len(items) < len(response_output):
            return False

        for output_item, input_item in zip(response_output, items):
            output_type = output_item.get("type")
            if output_type == "message":
                if input_item.get("role") != output_item.get("role", "assistant"):
                    return False

                output_content = output_item.get("content", [])
                if isinstance(output_content, list):
                    output_text = "".join(
                        part.get("text", "")
                        for part in output_content
                        if part.get("type") == "output_text"
                    )
                else:
                    output_text = str(output_content)

                input_content = input_item.get("content", "")
                if isinstance(input_content, list):
                    input_text = "".join(
                        part.get("text", "")
                        for part in input_content
                        if part.get("type") == "input_text"
                    )
                else:
                    input_text = str(input_content)

                if output_text != input_text:
                    return False
            elif output_type == "function_call":
                if input_item.get("type") != "function_call":
                    return False
                if input_item.get("call_id") != output_item.get("call_id"):
                    return False
            else:
                return False

        return True

    def _store_previous_response_state(
        self, response_id: str, full_input: list, response_output: list
    ):
        self._previous_response_id = response_id
        self._previous_input_length = len(full_input)
        self._previous_input_hash = self._hash_input_items(full_input)
        self._previous_response_output = response_output

    def _clear_previous_response_state(self):
        self._previous_response_id = None
        self._previous_input_length = None
        self._previous_input_hash = None
        self._previous_response_output = None

    def _clear_cancellation_state(self):
        self._current_response_id = None
        self._cancel_pending_response = False
        self._needs_drain = False

    async def _drain_cancelled_response(self):
        if not self._websocket:
            self._clear_cancellation_state()
            return

        logger.debug(f"{self}: Draining cancelled response events")
        try:
            while True:
                raw = await asyncio.wait_for(self._websocket.recv(), timeout=5.0)
                event = json.loads(raw)
                event_type = event.get("type")

                if event_type == "response.created" and self._cancel_pending_response:
                    response_id = event.get("response", {}).get("id")
                    self._cancel_pending_response = False
                    if response_id:
                        try:
                            await self._ws_send(
                                {"type": "response.cancel", "response_id": response_id}
                            )
                        except Exception:
                            pass
                    continue

                if event_type in ("response.completed", "response.failed", "response.incomplete"):
                    self._clear_cancellation_state()
                    return
        except (asyncio.TimeoutError, WebsocketReconnectedError, ConnectionClosed):
            self._clear_cancellation_state()

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)

        context = None
        if isinstance(frame, WarmupLLMFrame):
            asyncio.create_task(self._handle_warmup_frame(frame))
            return
        elif isinstance(frame, LLMContextFrame):
            context = frame.context
        elif isinstance(frame, LLMUpdateSettingsFrame):
            await self._update_settings(frame.settings)
            return
        else:
            await self.push_frame(frame, direction)

        if context:
            try:
                await self.push_frame(LLMFullResponseStartFrame())
                await self.start_processing_metrics()
                await self._process_context(context)
            except asyncio.CancelledError:
                if self._current_response_id:
                    try:
                        await self._ws_send(
                            {"type": "response.cancel", "response_id": self._current_response_id}
                        )
                    except Exception:
                        pass
                else:
                    self._cancel_pending_response = True
                self._current_response_id = None
                self._needs_drain = True
                raise
            except Exception as e:
                await self.push_error(ErrorFrame(error=f"Error during inference: {e}"))
            finally:
                await self.stop_processing_metrics()
                await self.push_frame(LLMFullResponseEndFrame())

    @traced_llm
    async def _process_context(self, context: LLMContext):
        if self._needs_drain:
            await self._drain_cancelled_response()

        adapter: OpenAIResponsesLLMAdapter = self.get_llm_adapter()
        logger.debug(
            f"{self}: Generating response from universal context "
            f"{adapter.get_messages_for_logging(context)}"
        )

        invocation_params = adapter.get_llm_invocation_params(
            context, system_instruction=self._system_instruction
        )
        full_input = invocation_params["input"]

        def build_params(*, apply_optimization: bool) -> dict:
            params = self._build_response_params(invocation_params)
            params.pop("stream", None)
            if apply_optimization:
                return self._apply_previous_response_optimization(params, full_input)
            return params

        async def send_and_receive(params: dict):
            await self._ensure_connected()
            await self.start_ttfb_metrics()
            await self._ws_send({"type": "response.create", **params})
            await self._receive_response_events(context, full_input)

        async def cleanup():
            self._clear_previous_response_state()
            await self.stop_ttfb_metrics()

        try:
            await send_and_receive(build_params(apply_optimization=True))
            return
        except _PreviousResponseNotFoundError:
            logger.warning(f"{self}: previous_response_not_found, retrying with full context")
            await cleanup()
        except _ConnectionLimitReachedError:
            logger.warning(f"{self}: WebSocket connection limit reached, retrying")
            await cleanup()
            await self._try_reconnect(report_error=self._report_error)
        except WebsocketReconnectedError:
            logger.warning(f"{self}: Connection recovered, retrying with full context")
            await cleanup()
        except Exception:
            await cleanup()
            raise

        try:
            await send_and_receive(build_params(apply_optimization=False))
        except Exception:
            await cleanup()
            raise

    async def _receive_response_events(self, context: LLMContext, full_input: list):
        function_calls: Dict[str, Dict[str, str]] = {}
        current_arguments: Dict[str, str] = {}

        while True:
            event = await self._ws_recv()
            event_type = event.get("type")

            if event_type == "response.created":
                self._current_response_id = event.get("response", {}).get("id")
                continue

            if event_type == "response.output_text.delta":
                item_id = event.get("item_id")
                if self._first_streamed_item_id is None:
                    self._first_streamed_item_id = item_id
                elif item_id != self._first_streamed_item_id:
                    # Azure gpt-4.1 occasionally emits a second message item
                    # that paraphrases the first. Drop it.
                    continue
                await self.stop_ttfb_metrics()
                await self._push_llm_text(event.get("delta", ""))

            elif event_type == "response.output_item.added":
                await self.stop_ttfb_metrics()
                item = event.get("item", {})
                if item.get("type") == "function_call":
                    item_id = item.get("id", "")
                    function_calls[item_id] = {
                        "name": item.get("name", ""),
                        "call_id": item.get("call_id", ""),
                        "arguments": "",
                    }
                    current_arguments[item_id] = ""

            elif event_type == "response.function_call_arguments.delta":
                item_id = event.get("item_id", "")
                if item_id in current_arguments:
                    current_arguments[item_id] += event.get("delta", "")

            elif event_type == "response.function_call_arguments.done":
                item_id = event.get("item_id", "")
                if item_id in function_calls:
                    function_calls[item_id]["arguments"] = event.get("arguments", "")

            elif event_type == "response.output_item.done":
                item = event.get("item", {})
                if item.get("type") == "function_call":
                    item_id = item.get("id", "")
                    if item_id in function_calls:
                        function_calls[item_id]["name"] = item.get("name", "")
                        function_calls[item_id]["call_id"] = item.get("call_id", "")
                        function_calls[item_id]["arguments"] = item.get("arguments", "")

            elif event_type == "response.completed":
                response = event.get("response", {})
                usage = response.get("usage")
                if usage:
                    input_details = usage.get("input_tokens_details") or {}
                    output_details = usage.get("output_tokens_details") or {}
                    tokens = LLMTokenUsage(
                        prompt_tokens=usage.get("input_tokens", 0),
                        completion_tokens=usage.get("output_tokens", 0),
                        total_tokens=usage.get("total_tokens", 0),
                        cache_read_input_tokens=input_details.get("cached_tokens", 0),
                        reasoning_tokens=output_details.get("reasoning_tokens", 0),
                    )
                    await self.start_llm_usage_metrics(tokens)

                self._full_model_name = response.get("model")

                response_id = response.get("id")
                if response_id:
                    self._store_previous_response_state(
                        response_id,
                        full_input,
                        response.get("output") or [],
                    )

                self._current_response_id = None
                self._first_streamed_item_id = None
                break

            elif event_type in ("response.failed", "response.incomplete"):
                response = event.get("response", {})
                status_details = response.get("status_details") or {}
                error_info = status_details.get("error") or {}
                error_msg = error_info.get("message", f"Response {event_type.split('.')[-1]}")
                self._current_response_id = None
                self._first_streamed_item_id = None
                await self.push_error(ErrorFrame(error=f"LLM response error: {error_msg}"))
                break

            elif event_type == "error":
                error = event.get("error", {})
                code = error.get("code", "")
                message = error.get("message", "Unknown error")
                self._current_response_id = None
                self._first_streamed_item_id = None

                if code == "previous_response_not_found":
                    raise _PreviousResponseNotFoundError(message)
                if code == "websocket_connection_limit_reached":
                    raise _ConnectionLimitReachedError(message)

                await self.push_error(ErrorFrame(error=f"WebSocket API error: {message}"))
                break

        if function_calls:
            await self.run_function_calls(self._process_function_calls(context, function_calls))


class OpenAIResponsesLLMService(_BaseOpenAIResponsesLLMService):
    """OpenAI Responses service using HTTP streaming transport."""

    InputParams = OpenAIResponsesInputParams

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)

        context = None
        if isinstance(frame, WarmupLLMFrame):
            asyncio.create_task(self._handle_warmup_frame(frame))
            return
        elif isinstance(frame, LLMContextFrame):
            context = frame.context
        elif isinstance(frame, LLMUpdateSettingsFrame):
            await self._update_settings(frame.settings)
            return
        else:
            await self.push_frame(frame, direction)

        if context:
            try:
                await self.push_frame(LLMFullResponseStartFrame())
                await self.start_processing_metrics()
                await self._process_context(context)
            except httpx.TimeoutException as e:
                await self._call_event_handler("on_completion_timeout")
                await self.push_error(ErrorFrame(error=f"LLM completion timeout: {e}"))
            except Exception as e:
                await self.push_error(ErrorFrame(error=f"Error during inference: {e}"))
            finally:
                await self.stop_processing_metrics()
                await self.push_frame(LLMFullResponseEndFrame())

    @traced_llm
    async def _process_context(self, context: LLMContext):
        adapter: OpenAIResponsesLLMAdapter = self.get_llm_adapter()
        logger.debug(
            f"{self}: Generating response from universal context "
            f"{adapter.get_messages_for_logging(context)}"
        )

        invocation_params = adapter.get_llm_invocation_params(
            context, system_instruction=self._system_instruction
        )

        params = self._build_response_params(invocation_params)

        await self.start_ttfb_metrics()
        await self.start_connection_metrics()

        try:
            if self._retry_on_timeout:
                try:
                    stream = await asyncio.wait_for(
                        self._client.responses.create(**params),
                        timeout=self._retry_timeout_secs,
                    )
                    await self.stop_connection_metrics(success=True, connection_type="http")
                except (APITimeoutError, asyncio.TimeoutError):
                    logger.debug(f"{self}: Retrying responses.create due to timeout")
                    stream = await self._client.responses.create(**params)
                    await self.stop_connection_metrics(success=True, connection_type="http")
            else:
                stream = await self._client.responses.create(**params)
                await self.stop_connection_metrics(success=True, connection_type="http")
        except Exception as e:
            await self.stop_connection_metrics(success=False, error=str(e), connection_type="http")
            raise

        function_calls: Dict[str, Dict[str, str]] = {}
        current_arguments: Dict[str, str] = {}
        first_streamed_item_id: Optional[str] = None

        @asynccontextmanager
        async def _closing(response_stream):
            chunk_iter = response_stream.__aiter__()
            try:
                yield chunk_iter
            finally:
                if hasattr(chunk_iter, "aclose"):
                    await chunk_iter.aclose()
                if hasattr(response_stream, "close"):
                    await response_stream.close()
                elif hasattr(response_stream, "aclose"):
                    await response_stream.aclose()

        async with _closing(stream) as event_iter:
            async for event in event_iter:
                if isinstance(event, ResponseTextDeltaEvent):
                    item_id = getattr(event, "item_id", None)
                    if first_streamed_item_id is None:
                        first_streamed_item_id = item_id
                    elif item_id != first_streamed_item_id:
                        # Azure gpt-4.1 occasionally emits a second message item
                        # that paraphrases the first. Drop it.
                        continue
                    await self.stop_ttfb_metrics()
                    await self._push_llm_text(event.delta)

                elif isinstance(event, ResponseOutputItemAddedEvent):
                    await self.stop_ttfb_metrics()
                    item = event.item
                    if isinstance(item, ResponseFunctionToolCall):
                        item_id = item.id or ""
                        function_calls[item_id] = {
                            "name": item.name,
                            "call_id": item.call_id,
                            "arguments": "",
                        }
                        current_arguments[item_id] = ""

                elif isinstance(event, ResponseFunctionCallArgumentsDeltaEvent):
                    item_id = event.item_id
                    if item_id in current_arguments:
                        current_arguments[item_id] += event.delta

                elif isinstance(event, ResponseFunctionCallArgumentsDoneEvent):
                    item_id = event.item_id
                    if item_id in function_calls:
                        function_calls[item_id]["arguments"] = event.arguments

                elif isinstance(event, ResponseOutputItemDoneEvent):
                    item = event.item
                    if isinstance(item, ResponseFunctionToolCall):
                        item_id = item.id or ""
                        if item_id in function_calls:
                            function_calls[item_id]["name"] = item.name
                            function_calls[item_id]["call_id"] = item.call_id
                            function_calls[item_id]["arguments"] = item.arguments

                elif isinstance(event, ResponseCompletedEvent):
                    response = event.response
                    if response.usage:
                        cached = (
                            response.usage.input_tokens_details.cached_tokens
                            if response.usage.input_tokens_details
                            else 0
                        )
                        reasoning = (
                            response.usage.output_tokens_details.reasoning_tokens
                            if response.usage.output_tokens_details
                            else 0
                        )
                        tokens = LLMTokenUsage(
                            prompt_tokens=response.usage.input_tokens,
                            completion_tokens=response.usage.output_tokens,
                            total_tokens=response.usage.total_tokens,
                            cache_read_input_tokens=cached,
                            reasoning_tokens=reasoning,
                        )
                        await self.start_llm_usage_metrics(tokens)

                    self._full_model_name = response.model

        if function_calls:
            await self.run_function_calls(self._process_function_calls(context, function_calls))


__all__ = [
    "OpenAIResponsesInputParams",
    "OpenAIResponsesLLMService",
    "OpenAIResponsesWebsocketLLMService",
]
