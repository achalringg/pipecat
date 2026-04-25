#
# Copyright (c) 2024-2026, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.services.openai.responses.llm import (
    OpenAIResponsesWebsocketLLMService,
    _ConnectionLimitReachedError,
    _PreviousResponseNotFoundError,
)


def _make_service(**kwargs):
    with patch.object(OpenAIResponsesWebsocketLLMService, "_create_client"):
        service = OpenAIResponsesWebsocketLLMService(api_key="test-key", **kwargs)
        service._client = AsyncMock()
        return service


def _ws_events(*events):
    ws = AsyncMock()
    ws.recv = AsyncMock(side_effect=[json.dumps(event) for event in events])
    ws.send = AsyncMock()
    ws.close = AsyncMock()
    ws.close_code = None
    return ws


class TestPreviousResponseOptimization:
    def test_same_input_same_hash(self):
        items = [{"role": "user", "content": "hello"}]
        assert OpenAIResponsesWebsocketLLMService._hash_input_items(items) == OpenAIResponsesWebsocketLLMService._hash_input_items(items)

    def test_matching_prefix_sends_incremental(self):
        service = _make_service()
        service._store_previous_response_state(
            "resp_123",
            [{"role": "user", "content": "hi"}],
            [
                {
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "hello"}],
                }
            ],
        )

        full_input = [
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "hello"},
            {"role": "user", "content": "how are you?"},
        ]

        params = service._apply_previous_response_optimization({"input": list(full_input)}, full_input)

        assert params["previous_response_id"] == "resp_123"
        assert params["input"] == [{"role": "user", "content": "how are you?"}]

    def test_output_mismatch_sends_full(self):
        service = _make_service()
        service._store_previous_response_state(
            "resp_123",
            [{"role": "user", "content": "hi"}],
            [
                {
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "hello"}],
                }
            ],
        )

        full_input = [
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "different"},
            {"role": "user", "content": "how are you?"},
        ]

        params = service._apply_previous_response_optimization({"input": list(full_input)}, full_input)

        assert "previous_response_id" not in params
        assert params["input"] == full_input


class TestReceiveResponseEvents:
    @pytest.mark.asyncio
    async def test_text_deltas_pushed_and_state_stored(self):
        service = _make_service()
        service._push_llm_text = AsyncMock()
        service.stop_ttfb_metrics = AsyncMock()
        service.start_llm_usage_metrics = AsyncMock()
        service._websocket = _ws_events(
            {"type": "response.output_text.delta", "delta": "Hello"},
            {"type": "response.output_text.delta", "delta": " world"},
            {
                "type": "response.completed",
                "response": {
                    "id": "resp_1",
                    "model": "gpt-4.1",
                    "output": [
                        {
                            "type": "message",
                            "role": "assistant",
                            "content": [{"type": "output_text", "text": "Hello world"}],
                        }
                    ],
                    "usage": {
                        "input_tokens": 10,
                        "output_tokens": 5,
                        "total_tokens": 15,
                        "input_tokens_details": {"cached_tokens": 2},
                        "output_tokens_details": {"reasoning_tokens": 1},
                    },
                },
            },
        )

        await service._receive_response_events(MagicMock(spec=LLMContext), [{"role": "user", "content": "hi"}])

        service._push_llm_text.assert_any_await("Hello")
        service._push_llm_text.assert_any_await(" world")
        assert service._previous_response_id == "resp_1"
        tokens = service.start_llm_usage_metrics.call_args[0][0]
        assert tokens.prompt_tokens == 10
        assert tokens.cache_read_input_tokens == 2
        assert tokens.reasoning_tokens == 1

    @pytest.mark.asyncio
    async def test_function_call_sequence(self):
        service = _make_service()
        service._push_llm_text = AsyncMock()
        service.stop_ttfb_metrics = AsyncMock()
        service.start_llm_usage_metrics = AsyncMock()
        service.run_function_calls = AsyncMock()
        service._websocket = _ws_events(
            {
                "type": "response.output_item.added",
                "item": {
                    "type": "function_call",
                    "id": "fc_1",
                    "name": "get_weather",
                    "call_id": "call_1",
                },
            },
            {
                "type": "response.function_call_arguments.delta",
                "item_id": "fc_1",
                "delta": '{"location":',
            },
            {
                "type": "response.function_call_arguments.delta",
                "item_id": "fc_1",
                "delta": ' "SF"}',
            },
            {
                "type": "response.output_item.done",
                "item": {
                    "type": "function_call",
                    "id": "fc_1",
                    "name": "get_weather",
                    "call_id": "call_1",
                    "arguments": '{"location": "SF"}',
                },
            },
            {
                "type": "response.completed",
                "response": {"id": "resp_1", "model": "gpt-4.1", "usage": None},
            },
        )

        await service._receive_response_events(MagicMock(spec=LLMContext), [])

        service.run_function_calls.assert_called_once()
        fc_list = service.run_function_calls.call_args[0][0]
        assert len(fc_list) == 1
        assert fc_list[0].function_name == "get_weather"
        assert fc_list[0].tool_call_id == "call_1"
        assert fc_list[0].arguments == {"location": "SF"}

    @pytest.mark.asyncio
    async def test_previous_response_not_found_raises(self):
        service = _make_service()
        service._websocket = _ws_events(
            {
                "type": "error",
                "error": {
                    "code": "previous_response_not_found",
                    "message": "Previous response missing",
                },
            }
        )

        with pytest.raises(_PreviousResponseNotFoundError):
            await service._receive_response_events(MagicMock(spec=LLMContext), [])

    @pytest.mark.asyncio
    async def test_connection_limit_reached_raises(self):
        service = _make_service()
        service._websocket = _ws_events(
            {
                "type": "error",
                "error": {
                    "code": "websocket_connection_limit_reached",
                    "message": "Connection limit reached",
                },
            }
        )

        with pytest.raises(_ConnectionLimitReachedError):
            await service._receive_response_events(MagicMock(spec=LLMContext), [])

    @pytest.mark.asyncio
    async def test_generic_error_pushes_error(self):
        service = _make_service()
        service.push_error = AsyncMock()
        service._websocket = _ws_events(
            {
                "type": "error",
                "error": {
                    "code": "server_error",
                    "message": "Internal server error",
                },
            }
        )

        await service._receive_response_events(MagicMock(spec=LLMContext), [])

        service.push_error.assert_called_once()
        assert "Internal server error" in service.push_error.call_args[0][0].error


class TestDrainCancelledResponse:
    @pytest.mark.asyncio
    async def test_drain_discards_until_terminal(self):
        service = _make_service()
        service._needs_drain = True
        service._websocket = _ws_events(
            {"type": "response.output_text.delta", "delta": "stale"},
            {"type": "response.completed", "response": {"id": "resp_old"}},
        )

        await service._drain_cancelled_response()

        assert not service._needs_drain

    @pytest.mark.asyncio
    async def test_drain_handles_pending_cancel(self):
        service = _make_service()
        service._needs_drain = True
        service._cancel_pending_response = True

        mock_ws = AsyncMock()
        mock_ws.recv = AsyncMock(
            side_effect=[
                json.dumps({"type": "response.created", "response": {"id": "resp_late"}}),
                json.dumps({"type": "response.failed", "response": {"id": "resp_late"}}),
            ]
        )
        mock_ws.send = AsyncMock()
        service._websocket = mock_ws

        await service._drain_cancelled_response()

        assert not service._needs_drain
        assert not service._cancel_pending_response
        assert any("response.cancel" in call.args[0] for call in mock_ws.send.call_args_list)


class TestConnectionLifecycle:
    @pytest.mark.asyncio
    async def test_disconnect_clears_previous_response_state(self):
        service = _make_service()
        service._store_previous_response_state("resp_1", [{"role": "user", "content": "hi"}], [])
        service.stop_all_metrics = AsyncMock()

        await service._disconnect_websocket()

        assert service._previous_response_id is None
        assert service._previous_input_hash is None

    @pytest.mark.asyncio
    async def test_drain_timeout_clears_state(self):
        service = _make_service()
        service._needs_drain = True
        service._websocket = AsyncMock()
        service._websocket.recv = AsyncMock(side_effect=asyncio.TimeoutError)

        await service._drain_cancelled_response()

        assert not service._needs_drain
