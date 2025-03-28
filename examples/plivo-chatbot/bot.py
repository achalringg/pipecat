"""Plivo Chatbot Implementation.

This module sets up and runs the Plivo chatbot using various services and processors
from the Pipecat framework.
"""

# Standard Library Imports
import asyncio
import base64
import io
import json
import os
import random
import sys
import time
from typing import List, Union

import aiocache

# Third-Party Imports
import aiohttp
import google.ai.generativelanguage as glm
import sentry_sdk
from backchannel import BackchannelProcessor
from deepgram import LiveOptions
from dotenv import load_dotenv
from helpers import (
    convert_tools_for_llm_provider,
    format_tts_text,
    get_cache_key,
    get_hostname,
    get_vad_params,
    initialize_tts_service,
    make_api_request,
)
from hold_detector import HoldDetector
from loguru import logger
from openai.types.chat import ChatCompletionToolParam
from rag.helpers import rag_tool
from rag.weaviate_script import get_weaviate_client
from response_handler import response_formatters
from starlette.websockets import WebSocket, WebSocketState
from transcript_service import save_audio_to_file, store_transcript
from voicemail_detector import VoicemailDetector
from weaviate.classes.query import Filter

# First-Party Imports
from pipecat.audio.filters.noisereduce_filter import NoisereduceFilter
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.frames.frames import (
    BotSpeakingFrame,
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    CancelFrame,
    EndFrame,
    EndTaskFrame,
    Frame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMMessagesFrame,
    LLMTextFrame,
    TextFrame,
    TranscriptionFrame,
    TranscriptionMessage,
    TranscriptionUpdateFrame,
    TTSSpeakFrame,
    VADParamsUpdateFrame,
)
from pipecat.observers.base_observer import BaseObserver
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.llm_response import (
    LLMAssistantResponseAggregator,
    LLMUserContextAggregator,
    LLMUserResponseAggregator,
)
from pipecat.processors.aggregators.openai_llm_context import (
    OpenAILLMContext,
    OpenAILLMContextFrame,
)
from pipecat.processors.audio.audio_buffer_processor import AudioBufferProcessor
from pipecat.processors.audio.vad.silero import SileroVAD
from pipecat.processors.dtmf_aggregator import DTMFAggregator
from pipecat.processors.filters.stt_mute_filter import (
    STTMuteConfig,
    STTMuteFilter,
    STTMuteStrategy,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.processors.metrics.sentry import SentryMetrics

# Local Application Imports
from pipecat.processors.transcript_processor import TranscriptProcessor, UserTranscriptProcessor
from pipecat.processors.two_stage_user_idle_processor import TwoStageUserIdleProcessor
from pipecat.processors.user_idle_processor import UserIdleProcessor
from pipecat.serializers.exotel import ExotelFrameSerializer
from pipecat.serializers.plivo import PlivoFrameSerializer
from pipecat.services.ai_services import LLMService, STTService
from pipecat.services.azure import AzureSTTService, AzureTTSService
from pipecat.services.cartesia import CartesiaHttpTTSService, CartesiaTTSService
from pipecat.services.deepgram import DeepgramSTTService, DeepgramTTSService
from pipecat.services.elevenlabs import ElevenLabsTTSService
from pipecat.services.gladia import GladiaSTTService
from pipecat.services.google import (
    GoogleLLMContext,
    GoogleLLMOpenAIBetaService,
    GoogleLLMService,
    GoogleSTTService,
    GoogleTTSService,
)
from pipecat.services.groq import GroqLLMService
from pipecat.services.openai import BaseOpenAILLMService, OpenAILLMService
from pipecat.transcriptions.language import Language
from pipecat.transports.network.fastapi_websocket import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)
from pipecat.vad.silero import SileroVADAnalyzer


class TranscriptHandler:
    """Handles real-time transcript processing and output.

    Maintains a list of conversation messages and outputs them to a log
    as they are received. Each message includes its timestamp and role.

    Attributes:
        messages: List of all processed transcript messages
    """

    def __init__(self, logger):
        """Initialize handler with log output."""
        self.messages: List[TranscriptionMessage] = []
        self.logger = logger

    async def on_transcript_update(
        self, processor: TranscriptProcessor, frame: TranscriptionUpdateFrame
    ):
        """Handle new transcript messages.

        Args:
            processor: The TranscriptProcessor that emitted the update
            frame: TranscriptionUpdateFrame containing new messages
        """
        self.logger.debug(f"Received transcript update with {len(frame.messages)} new messages")

        for msg in frame.messages:
            self.messages.append(msg)


# Initialize Environment Variables
load_dotenv(override=True)

# sentry_sdk.init(
#     dsn=os.getenv("SENTRY_DSN"),
#     server_name=get_hostname(),
#     environment=os.getenv("ENVIRONMENT"),
#     sample_rate=0.5,
# )

# logger.remove(0)
# logger.add(sys.stderr, level="DEBUG")


# Define TTSCompletionListener
class TTSCompletionListener(FrameProcessor):
    def __init__(self, tts_done_event, **kwargs):
        super().__init__(**kwargs)
        self.tts_done_event = tts_done_event
        self.waiting_for_final_tts = False  # Initialize the flag

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await self.push_frame(frame, direction)
        if self.waiting_for_final_tts and isinstance(frame, BotStoppedSpeakingFrame):
            self.tts_done_event.set()
            self.waiting_for_final_tts = False  # Reset the flag


def create_plivo_auth_headers(call_id, stream_id):
    auth_id = os.getenv("PLIVO_AUTH_ID")
    auth_token = os.getenv("PLIVO_AUTH_TOKEN")

    # Create the Basic Auth token
    auth_string = f"{auth_id}:{auth_token}"
    auth_bytes = auth_string.encode("ascii")
    base64_bytes = base64.b64encode(auth_bytes)
    base64_auth = base64_bytes.decode("ascii")
    plivo_url = f"https://api.plivo.com/v1/Account/{auth_id}/Call/{call_id}/Stream/{stream_id}/"
    headers = {
        "Authorization": f"Basic {base64_auth}",
        "Content-Type": "application/json",
    }
    return plivo_url, headers


# Create cache instance
cache = aiocache.Cache(aiocache.SimpleMemoryCache)


def get_telephony_serialiser(provider, stream_id):
    if provider == "plivo":
        return PlivoFrameSerializer(stream_id=stream_id)
    elif provider == "exotel":
        return ExotelFrameSerializer(stream_sid=stream_id)
    elif provider == "custom":
        return ExotelFrameSerializer(stream_sid=stream_id)


async def cleanup_connection(
    callback_call_id,
    context_aggregator,
    transcript_handler: TranscriptHandler,
    task,
    task_references,
    function_call_monitor=list(),
    record_locally=False,
):

    logger.info(f"Performing connection cleanup for {callback_call_id}", call_id=callback_call_id)
    # await task.queue_frame(CancelFrame())
    await task.cancel()
    if transcript_handler.messages:
        history = [
            {"role": msg.role, "content": msg.content} for msg in transcript_handler.messages
        ]
    else:
        history = context_aggregator.assistant().context.get_messages_for_persistent_storage()
        
    await store_transcript(callback_call_id, history, record_locally)
    logger.debug(f"Stored transcript with length: {len(history)}", call_id=callback_call_id)
    # await task.queue_frame(CancelFrame())
    # await task.cancel()
    for t in task_references:
        logger.debug("Cancelling new bot tasks", call_id=callback_call_id)
        t.cancel()
    task_references.clear()
    if function_call_monitor:
        function_call_monitor_dict = {i: True for i in list(set(function_call_monitor))}
        logger.info(f"updating db for all function calls {function_call_monitor_dict}", call_id=callback_call_id)
        current_analysis_value = await fetch_column_value("calls", callback_call_id, ["analysis"])
        if current_analysis_value.get("data"):
            current_analysis_value = current_analysis_value["data"][0]["analysis"]
            current_analysis_value.update(function_call_monitor_dict)
            update_db_response = await update_db(
                "calls", callback_call_id, {"analysis": current_analysis_value}
            )
            logger.info(f"Update db response for id {callback_call_id}: {update_db_response}",call_id=callback_call_id)
        else:
            logger.error(f"Failed to fetch column value for id {callback_call_id} ", call_id)


async def end_call(
    provider,
    call_id,
    stream_id,
    websocket: WebSocket,
    callback_call_id,
    context_aggregator,
    transcript_handler,
    task,
    task_references,
    record_locally=False,
):
    try:
        if provider == "plivo":
            async with aiohttp.ClientSession() as session:
                plivo_url, headers = create_plivo_auth_headers(call_id, stream_id)
                logger.debug(f"Making call to Plivo URL to end call:{plivo_url}", call_id=callback_call_id)

                async with session.delete(plivo_url, headers=headers) as response:
                    if response.status == 204:
                        logger.info("Successfully informed Plivo to end the call.", call_id=callback_call_id)
                        return True
                    else:
                        logger.error(
                            f"Failed to end the call with Plivo. Status: {response.status}", call_id=callback_call_id
                        )
                        return False
        elif provider == "exotel":
            if websocket.client_state != WebSocketState.DISCONNECTED:
                await websocket.close()
                await cleanup_connection(
                    callback_call_id,
                    context_aggregator,
                    transcript_handler,
                    task,
                    task_references,
                    record_locally,
                )
            return True
        elif provider == "custom":
            if websocket.client_state != WebSocketState.DISCONNECTED:
                await websocket.close()
                await cleanup_connection(
                    callback_call_id,
                    context_aggregator,
                    transcript_handler,
                    task,
                    task_references,
                    record_locally,
                )
            return True
    except Exception as e:
        logger.exception("End call failed", call_id=callback_call_id)
        return False


async def fetch_column_value(table_name: str, primary_id: str, column_name: list[str]):
    logger.info(f"Fetching column value for call {primary_id} from table {table_name}")
    url = f"{os.getenv('CALLING_BACKEND_URL')}/external_hook/fetch_column_value"
    payload = {"table_name": table_name, "column_info": {"id": primary_id, "values": column_name}}
    headers = {
        "X-API-KEY": os.getenv("CALLING_BACKEND_API_KEY"),
        "Content-Type": "application/json",
    }
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, headers=headers) as response:
                if response.status != 200:
                    logger.error(
                        f"Failed API call. Status: {response.status}, Response: {await response.text()}"
                    )
                    return {}
                response_data = await response.json()
                return response_data
    except Exception as e:
        logger.exception(f"Error in fetch_column_value: {str(e)}")
        return {}


async def update_db(table_name: str, primary_id: str, column_values: dict[str, any]):
    url = f"{os.getenv('CALLING_BACKEND_URL')}/external_hook/update_db"

    payload = {
        "table_name": table_name,
        "update_info": [{"id": primary_id, "values": column_values}],
    }

    headers = {
        "X-API-KEY": os.getenv("CALLING_BACKEND_API_KEY"),
        "Content-Type": "application/json",
    }

    async with aiohttp.ClientSession() as session:
        async with session.post(url, json=payload, headers=headers) as response:
            if response.status == 200:
                return True
            else:
                logger.error(f"{primary_id} Failed to update db: {response.text}")
                return False


# Define BotSpeakingFrameMonitor
class BotSpeakingFrameMonitor(FrameProcessor):
    def __init__(self, final_message_done_event, vad_params_idle, vad_params_speaking, **kwargs):
        super().__init__(**kwargs)
        self.final_message_done_event = final_message_done_event
        self.waiting_for_final_message = False
        self.last_frame_time = None
        self.vad_params_idle = vad_params_idle
        self.vad_params_speaking = vad_params_speaking

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        await self.push_frame(frame, direction)
        if self.vad_params_speaking:
            if isinstance(frame, BotStoppedSpeakingFrame):
                await self.push_frame(
                    VADParamsUpdateFrame(self.vad_params_idle), FrameDirection.UPSTREAM
                )

            elif isinstance(frame, BotStartedSpeakingFrame):
                await self.push_frame(
                    VADParamsUpdateFrame(self.vad_params_speaking), FrameDirection.UPSTREAM
                )
        if self.waiting_for_final_message and isinstance(frame, BotSpeakingFrame):
            self.last_frame_time = asyncio.get_event_loop().time()


async def cache_and_process_api_response(
    response_json, tool_config, function_name, args, use_cache, cache_ttl
):
    """Process API response: cache raw result and apply response handler if needed."""
    # Cache the raw result before applying response handler
    if use_cache:
        cache_key = await get_cache_key(function_name, args)
        await cache.set(cache_key, response_json, ttl=cache_ttl)
        logger.debug(f"Cached result for {function_name} with key {cache_key}, TTL {cache_ttl}s")

    # Apply response handler if specified
    response_handler = tool_config.get("response_formatter")
    if response_handler and response_handler in response_formatters:
        response_json = await response_formatters[response_handler](response_json, args)

    return response_json


async def run_bot(
    websocket_client: WebSocket, call_id, stream_id, callback_call_id, call_config=None
):
    bot_logger = logger.bind(call_id=callback_call_id or call_id)
    bot_logger.info(f"Call config: {call_config}")
    # Default configurations
    llm_model = "gpt-4o-mini"
    llm_provider = "openai"  # Added llm_provider to config Groq
    tts_provider = "azure"
    voicemail_detect = False
    call_hold_config = {"detect": False, "end_count": 3}
    tts_voice = "en-US-SaraNeural"
    intro_message = "Hi there!"
    language = "en-IN"
    prompt = "You are a helpful LLM in an audio call. Your goal is to demonstrate your capabilities in a succinct way. Your output will be converted to audio so don't include special characters in your answers. Respond to what the user said in a creative and helpful way. When you feel the conversation has reached a natural conclusion, you can use the end_call function to end the call."
    stt_provider = "azure"
    mute_during_intro = False
    mute_while_bot_speaking = False
    advanced_vad = True
    telephony_provider = "plivo"
    collection_name = os.getenv("WEAVIATE_COLLECTION_NAME")
    kb_name_to_id_map = {}
    idle_timeout_warning = 5
    idle_timeout_end = 10
    pre_query_phrases = [
        "Let me check this for you",
        "Give me a second to look this up",
        "Hang on, I'm checking for that!",
        "Give me a moment to find that information!",
    ]
    # Override defaults with call_config if provided

    function_call_monitor = list()

    if call_config:
        bot_logger.debug("Overrriding values", call_config)
        pre_query_phrases = call_config.get("pre_query_response_phrases", pre_query_phrases)
        llm_model = call_config.get("llm_model", llm_model)
        llm_provider = call_config.get(
            "llm_provider", llm_provider
        )  # Getting llm_provider from config
        tts_provider = call_config.get("tts_provider", tts_provider)
        tts_voice = call_config.get("voice", tts_voice)
        intro_message = call_config.get("intro_message") or intro_message

        # Check if we should record locally instead of using Plivo's recording
        record_locally = call_config.get("record", False)
        audio_buffer = None

        kb_name_to_id_map = call_config.get("kb_name_to_id_map", kb_name_to_id_map)
        collection_name = call_config.get("collection_name", collection_name)
        voicemail_detect = call_config.get("voicemail_detect", voicemail_detect)
        call_hold_config = call_config.get("call_hold_config", call_hold_config)
        prompt = call_config.get("prompt", prompt)
        prompt += "\nNote: Today's date is : " + time.strftime("%d %B,%Y and day is %A.")

        # Create audio processor if we're recording locally
        if record_locally:
            audio_buffer = AudioBufferProcessor(
                sample_rate=8000,
                num_channels=1,  # Mono
                buffer_size=0,  # Only trigger at end of recording
                user_continuous_stream=True,
            )

            # Register event handler
            @audio_buffer.event_handler("on_audio_data")
            async def on_audio_data(buffer, audio, sample_rate, num_channels):
                await save_audio_to_file(
                    audio, sample_rate, num_channels, callback_call_id or call_id
                )

        if call_config.get("use_rag", False):
            prompt += "\nTo retrieve information using the knowledgebase invoke the function query_knowledge_base with user query and the name of the knowledgebase."
            # connect to weaviate
            weaviate_client = get_weaviate_client()
            await weaviate_client.connect()

        language = call_config.get("language", language)
        stt_provider = call_config.get("stt_provider", stt_provider)
        mute_during_intro = call_config.get("mute_during_intro", mute_during_intro)
        mute_while_bot_speaking = call_config.get(
            "mute_while_bot_speaking", mute_while_bot_speaking
        )
        idle_timeout_warning = call_config.get("idle_timeout_warning", idle_timeout_warning)
        idle_timeout_end = call_config.get("idle_timeout_end", idle_timeout_end)
        if language.lower() == "hi-in":
            language = "hi"
        advanced_vad = call_config.get("advanced_vad", advanced_vad)
        telephony_provider = call_config.get("telephony_provider", telephony_provider)
        vad_input = call_config.get("vad_input")

    # Create the final_message_done_event for synchronization
    final_message_done_event = asyncio.Event()
    vad_params_speaking, vad_params_bot_silent = get_vad_params(advanced_vad, vad_input)
    bot_speaking_frame_monitor = BotSpeakingFrameMonitor(
        final_message_done_event, vad_params_bot_silent, vad_params_speaking
    )

    # Create transcript processor and handler
    transcript = TranscriptProcessor()
    transcript_handler = TranscriptHandler(bot_logger)

    transport = FastAPIWebsocketTransport(
        websocket=websocket_client,
        params=FastAPIWebsocketParams(
            audio_out_enabled=True,
            add_wav_header=False,
            vad_enabled=True,
            vad_analyzer=SileroVADAnalyzer(),
            vad_audio_passthrough=True,
            serializer=get_telephony_serialiser(telephony_provider, stream_id),
            # audio_out_sample_rate=16000 if tts_provider == "elevenlabs" else 24000,
            # audio_in_filter=NoisereduceFilter(),
        ),
    )

    if llm_provider == "groq":  # Condition to use GroqLLMService
        llm = GroqLLMService(
            api_key=os.getenv("GROQ_API_KEY"),
            model=llm_model,
            metrics=SentryMetrics(),
        )
    elif llm_provider == "google":
        llm = GoogleLLMOpenAIBetaService(api_key=os.getenv("GEMINI_API_KEY"), model=llm_model)
    else:  # Default to OpenAILLMService if llm_provider is not groq
        llm = OpenAILLMService(
            api_key=os.getenv("OPENAI_API_KEY"),
            model=llm_model,
            # metrics=SentryMetrics(),
        )

    # In the run_bot function, before defining end_call_function
    task_references = []

    async def end_call_function(function_name, tool_call_id, args, llm, context, result_callback):
        function_call_monitor.append("end_call_called")

        bot_logger.debug("End call function called")

        final_message = args["final_message"]
        await llm.push_frame(TTSSpeakFrame(final_message))

        # Set the flag to start monitoring
        bot_speaking_frame_monitor.waiting_for_final_message = True
        bot_speaking_frame_monitor.last_frame_time = None

        # Start monitoring for BotSpeakingFrame inactivity
        async def wait_for_bot_speaking_inactivity():
            try:
                while True:
                    await asyncio.sleep(0.2)
                    if bot_speaking_frame_monitor.last_frame_time is None:
                        continue
                    elapsed = (
                        asyncio.get_event_loop().time() - bot_speaking_frame_monitor.last_frame_time
                    )
                    if elapsed >= 1.5:
                        # No BotSpeakingFrame received for 2 seconds
                        break
                # Set the event
                final_message_done_event.set()
            except asyncio.CancelledError:
                final_message_done_event.set()
                raise

        # Start the monitoring task
        inactivity_task = asyncio.create_task(wait_for_bot_speaking_inactivity())
        task_references.append(inactivity_task)

        # Wait for the event
        bot_logger.debug("Waiting for final message audio to finish...")
        await final_message_done_event.wait()
        bot_logger.debug("Final message audio has been sent.")

        # Reset the flag
        bot_speaking_frame_monitor.waiting_for_final_message = False

        success = await end_call(
            telephony_provider,
            call_id,
            stream_id,
            websocket_client,
            callback_call_id,
            context_aggregator,
            transcript_handler,
            task,
            task_references,
            record_locally,
        )

    async def generic_function_handler(
        function_name, tool_call_id, args, llm, context, result_callback
    ):
        bot_logger.debug(f"Generic function handler called for function: {function_name}")
        function_call_monitor.append(f"{function_name}_called")
        # speak a filler word only 60% of the times
        if random.random() < 0.6:
            phrase = random.choice(pre_query_phrases)
            await tts.say(phrase)
        tool_config = None
        if call_config and call_config.get("tools"):
            for tool in call_config.get("tools"):
                if tool["name"] == function_name:
                    tool_config = tool
                    break
        if not tool_config:
            await result_callback(
                {"status": "error", "message": f"Tool '{function_name}' not found in call config."}
            )
            return

        if "http" in tool_config:
            # Check if caching is enabled for this tool
            use_cache = tool_config.get("cache_response", False)
            cache_ttl = tool_config.get("cache_ttl", 300)  # Default 5 minutes TTL

            # Try to get from cache if caching is enabled
            if use_cache:
                cache_key = await get_cache_key(function_name, args)
                cached_result = await cache.get(cache_key)
                if cached_result:
                    bot_logger.debug(f"Cache hit for {function_name} with key {cache_key}")

                    # Apply response handler if specified
                    response_formatter = tool_config.get("response_formatter")
                    if response_formatter and response_formatter in response_formatters:
                        cached_result = await response_formatters[response_formatter](
                            cached_result, args
                        )
                    await result_callback({"status": "success", "data": cached_result})
                    return
            http_config = tool_config["http"]
            # Get the URL from http_config - note that modifying this local variable
            # won't affect the original http_config dictionary
            url = http_config.get("url")
            method = http_config.get("method", "POST")
            headers = http_config.get("headers", {}).copy()  # Create a copy of headers

            # Add Content-Type header if not present
            if "Content-Type" not in headers:
                headers["Content-Type"] = "application/json"

            body = http_config.get("body")
            if body and isinstance(body, dict):
                body = body.copy()  # Create a copy of body if it exists and is a dict

            # Replace variables in headers
            for header_key, header_value in headers.items():
                if isinstance(header_value, str) and "{{" in header_value:
                    for arg_key, arg_value in args.items():
                        headers[header_key] = header_value.replace(
                            f"{{{{{arg_key}}}}}", str(arg_value)
                        )

            # Prepare data for the request
            request_data = {}
            if body:
                if isinstance(body, dict):
                    # Replace variables in the body
                    for body_key, body_value in body.items():
                        if isinstance(body_value, str) and "{{" in body_value:
                            for arg_key, arg_value in args.items():
                                body[body_key] = body_value.replace(
                                    f"{{{{{arg_key}}}}}", str(arg_value)
                                )
                    request_data = body
                else:
                    await result_callback(
                        {
                            "status": "error",
                            "message": f"Body for tool '{function_name}' must be a dictionary.",
                        }
                    )
                    return
            else:
                request_data = args

            if "{{" in url:
                for arg_key, arg_value in args.items():
                    url = url.replace(f"{{{{{arg_key}}}}}", str(arg_value))

            bot_logger.debug(f"Making API call: url: {url} headers: {headers} body:{request_data}")

            try:
                async with aiohttp.ClientSession() as session:
                    response_json = await make_api_request(
                        session,
                        method,
                        url,
                        headers,
                        request_data if method.upper() != "GET" else None,
                    )

                    # Process the response
                    processed_response = await cache_and_process_api_response(
                        response_json, tool_config, function_name, args, use_cache, cache_ttl
                    )
                    await result_callback({"status": "success", "data": processed_response})
            except Exception as e:
                bot_logger.error(f"Error executing HTTP request for function '{function_name}': {e}")
                await result_callback({"status": "error", "message": str(e)})
        else:
            await result_callback(
                {
                    "status": "error",
                    "message": f"No HTTP configuration found for tool '{function_name}'.",
                }
            )

    # Register the end_call function
    llm.register_function("end_call", end_call_function)

    base_tools = [
        {
            "name": "end_call",
            "description": "End the current call when the conversation has reached a natural conclusion or user says bye or tells to cut the call or speak with you later as they are busy.",
            "parameters": {
                "type": "object",
                "properties": {
                    "final_message": {
                        "type": "string",
                        "description": "The final message to say to the user before ending the call. Should be a polite goodbye message appropriate for the conversation context. Keep is short and less than 15 words.",
                    }
                },
                "required": ["final_message"],
            },
        }
    ]

    async def query_knowledge_base(
        function_name, tool_call_id, arguments, llm, context, result_callback
    ):
        function_call_monitor.append("query_knowledge_base_called")
        phrase = random.choice(pre_query_phrases)
        await tts.say(phrase)
        """Query the knowledge base for the answer to the question."""
        bot_logger.info(f"Querying knowledge base for question: {arguments['question']}")
        question = arguments["question"]
        formatting_instructions = """
        Format the result in a concise answer the number of words should be less than 50 words. Answer only to the query which user asked and don't add anything from your side. Also this will be used in a call conversation so change the numbers to words wherever relevant. query-> 
        """
        formatting_instructions += question

        kb_id = kb_name_to_id_map[arguments["rag_file_name"]]
        start = time.perf_counter()

        collection = weaviate_client.collections.get(collection_name)
        answer = (
            await collection.generate.near_text(
                query=question,
                limit=4,
                grouped_task=formatting_instructions,
                filters=Filter.by_property("knowledge_base_id").equal(kb_id),
            )
        ).generated

        # in case someone passes invalid knowledgebase
        if answer == None:
            bot_logger.debug("kb_id not found on weaviate!")
            answer = "I am sorry i couldn't find anything!"

        end = time.perf_counter()
        bot_logger.info(f"Time taken: {end - start:.2f} seconds")
        await result_callback(answer)

    # make this dynamic later on
    if call_config and call_config.get("use_rag", False):
        base_tools.append(rag_tool)
        llm.register_function("query_knowledge_base", query_knowledge_base)

    if call_config and call_config.get("tools"):
        for tool in call_config.get("tools"):
            if tool["name"] != "end_call":  # avoid duplicates
                llm.register_function(tool["name"], generic_function_handler)
                base_tools.append(tool)

    # Convert to provider-specific format
    tools = convert_tools_for_llm_provider(base_tools, llm_provider)

    if stt_provider == "deepgram":
        keywords = []
        if language.startswith("hi"):
            keywords.extend(["हाँ:1.5", "हाँ जी:1.5"])
        elif language.startswith("en"):
            keywords.extend(["ha:1.5", "haan:1.5"])
        live_options = LiveOptions(
            model="nova-2-phonecall" if language.startswith("en") else "nova-2",
            language=language,
            # sample_rate=16000,
            encoding="linear16",
            channels=1,
            interim_results=True,
            smart_format=False,
            numerals=False,
            punctuate=True,
            profanity_filter=True,
            vad_events=False,
            keywords=keywords,
        )
        stt = DeepgramSTTService(
            api_key=os.getenv("DEEPGRAM_API_KEY"),
            live_options=live_options,
            audio_passthrough=record_locally,
            # metrics=SentryMetrics(),
        )
    elif stt_provider == "google":
        bot_logger.debug("Google STT initilaising")
        languages = list({Language(language), Language.EN_IN})
        # list of languages you want to support; adjust if needed
        stt = GoogleSTTService(
            params=GoogleSTTService.InputParams(
                languages=languages, enable_automatic_punctuation=False, model="latest_short"
            ),
            credentials_path="creds.json",  # your service account JSON file,
            location="us",
            audio_passthrough=record_locally,
            # metrics=SentryMetrics(),
        )
        bot_logger.debug("Google STT initiaised")
    elif stt_provider == "azure":
        stt = AzureSTTService(
            api_key=os.getenv("AZURE_SPEECH_API_KEY"),
            region=os.getenv("AZURE_SPEECH_REGION"),
            language=Language(language),
            audio_passthrough=record_locally,
            # metrics=SentryMetrics(),
            # multi_lingual=[Language(language), Language.EN_IN],
        )
    elif stt_provider == "gladia":
        params = GladiaSTTService.InputParams(language=Language(language))
        stt = GladiaSTTService(
            api_key=os.getenv("GLADIA_API_KEY"),
            params=params,
            audio_passthrough=record_locally,
            metrics=SentryMetrics(),
        )

    tts = initialize_tts_service(
        tts_provider=tts_provider,
        language=language,
        voice=tts_voice,
        text_formatter=lambda text: format_tts_text(text, language),
        azure_api_key=os.getenv("AZURE_SPEECH_API_KEY"),
        azure_region=os.getenv("AZURE_SPEECH_REGION"),
        elevenlabs_api_key=os.getenv("ELEVENLABS_API_KEY"),
        google_credentials_path="creds.json",
        deepgram_api_key=os.getenv("DEEPGRAM_API_KEY"),
        cartesia_api_key=os.getenv("CARTESIA_API_KEY"),
        tts_model=call_config.get(
            "tts_model", "sonic-2" if tts_provider == "cartesia" else "eleven_turbo_v2_5"
        ),
        voice_config=call_config.get("voice_config", {}),
    )

    messages = [
        {
            "role": "system",
            "content": prompt,
        },
        {"role": "assistant", "content": intro_message},
    ]

    async def warning_callback(idle_processor: TwoStageUserIdleProcessor):
        function_call_monitor.append("warning_callback_called")
        bot_logger.debug("Idle warning: asking the user if they are present.")
        # await tts.say("I couldn't catch that. Are you still there?")
        if idle_processor.last_speaker == "user":
            message = {
                "role": "system",
                "content": "Politely and briefly ask them to repeat as you couldn't hear. Eg: English: Sorry can you please reapeat?; Hindi: माफ़ कीजिए, क्या आप कृपया दुबारा बोल सकते हैं?",
            }

        else:
            message = {
                "role": "system",
                "content": "The user has been quiet. Politely and briefly ask if they're still there.",
            }

        # if llm_provider == "google":
        #     google_message = glm.Content(role="user", parts=[glm.Part(text=message["content"])])
        #     context.add_message(google_message)
        #     # await llm.queue_frame(OpenAILLMContextFrame(context), FrameDirection.DOWNSTREAM)
        #     await user_idle.push_frame(LLMMessagesFrame(context.messages))

        #     # await user_idle.push_frame(
        #     #     LLMMessagesFrame(
        #     #         GoogleLLMContext.from_standard_message(message=m) for m in context.messages
        #     #     )
        #     # )
        # else:
        context.add_message(message)
        await user_idle.push_frame(LLMMessagesFrame(context.messages))

    async def end_callback(
        idle_processor: Union[UserIdleProcessor, TwoStageUserIdleProcessor, None],
    ):
        bot_logger.debug("Ending call")
        success = await end_call(
            telephony_provider,
            call_id,
            stream_id,
            websocket_client,
            callback_call_id,
            context_aggregator,
            transcript_handler,
            task,
            task_references,
            record_locally,
        )
        # try:
        #     if not success:
        #         await user_idle.cleanup()
        # except Exception as e:
        #     logger.error(f"Exception while cleaning useridle processor: {e}")

    if idle_timeout_warning == 0 or idle_timeout_warning == idle_timeout_end:
        user_idle = UserIdleProcessor(callback=end_callback, timeout=idle_timeout_end)
    else:
        user_idle = TwoStageUserIdleProcessor(
            warning_timeout=idle_timeout_warning,
            end_timeout=idle_timeout_end,
            warning_callback=warning_callback,
            end_callback=end_callback,
        )

    # if llm_provider == "google":
    #     context = OpenAILLMContext(messages, tools)
    #     context = GoogleLLMContext.upgrade_to_google(context)
    # else:
    context = OpenAILLMContext(messages, tools)

    # Add call_id and stream_id to context for end_call function
    context.call_id = call_id
    context.stream_id = stream_id
    context_aggregator = llm.create_context_aggregator(context)

    pipeline_steps = [
        transport.input(),  # Websocket input from client
    ]

    if mute_during_intro or mute_while_bot_speaking:
        # Mute during first speech only
        mute_strategy = {STTMuteStrategy.FUNCTION_CALL}
        if mute_during_intro:
            mute_strategy.add(STTMuteStrategy.MUTE_UNTIL_FIRST_BOT_COMPLETE)
        if mute_while_bot_speaking:
            mute_strategy.add(STTMuteStrategy.ALWAYS)
        stt_mute_filter_config = STTMuteConfig(strategies=mute_strategy)
        stt_mute_filter = STTMuteFilter(config=stt_mute_filter_config)
        pipeline_steps.append(stt_mute_filter)
    pipeline_steps.extend(
        [
            stt,  # Speech-To-Text
        ]
    )
    if mute_during_intro or mute_while_bot_speaking:
        # Processor to handle voicemail and when the user puts the call on hold.
        if voicemail_detect:
            voicemail_detector = VoicemailDetector(
                end_callback=end_callback, vad_params_bot_silent=vad_params_bot_silent
            )
            pipeline_steps.append(voicemail_detector)

    if call_hold_config.get("detect", False):
        hold_detector = HoldDetector(
            end_callback=end_callback, end_count=call_hold_config.get("end_count", 3)
        )
        pipeline_steps.append(hold_detector)

    if call_config.get("filler_config", {}).get("enable_filler_words", False):
        backchannel_processor = BackchannelProcessor(
            transport=transport.output(),
            backchannel_base_dir="fillers",
            voice=tts_voice,
            words=call_config.get("filler_config", {}).get("filler_words", []),
            language=language,
            filler_frequency=call_config.get("filler_config", {}).get("filler_frequency", 0.2),
        )
        pipeline_steps.append(backchannel_processor)

    if call_config.get("dtmf_input"):
        dtmf_input = call_config.get("dtmf_input")
        dtmf_timeout = dtmf_input.get("timeout", 3.0)
        dtmf_digits = dtmf_input.get("digits")
        end_on_str = dtmf_input.get("end", "")
        reset_on_str = dtmf_input.get("reset", "")
        dtmf_end_on = set(end_on_str.split(",")) if end_on_str else set()
        dtmf_reset_on = set(reset_on_str.split(",")) if reset_on_str else set()
        dtmf_aggregator = DTMFAggregator(
            timeout=dtmf_timeout,
            digits=dtmf_digits,
            end_on=dtmf_end_on,
            reset_on=dtmf_reset_on,
        )
        pipeline_steps.extend([dtmf_aggregator])

    pipeline_steps.extend(
        [
            transcript.user(),
            user_idle,
            context_aggregator.user(),
            llm,  # LLM
            tts,  # Text-To-Speech
            bot_speaking_frame_monitor,  # Add BotSpeakingFrameMonitor here
            transport.output(),  # Websocket output to client
        ]
    )

    # Add audio buffer processor to pipeline if needed
    if record_locally and audio_buffer:
        logger.debug("Adding audio_buffer")
        pipeline_steps.append(audio_buffer)

    pipeline_steps.extend(
        [
            transcript.assistant(),
            context_aggregator.assistant(),
        ]
    )

    pipeline = Pipeline(pipeline_steps)

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            allow_interruptions=True,
            enable_metrics=True,
            audio_in_sample_rate=8000,
            audio_out_sample_rate=8000,
            start_metadata={
                "voicemail_detect": voicemail_detect,
                "call_id": callback_call_id or call_id,
            },
        ),
    )

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        bot_logger.info("New client connection")
        # Start recording if enabled
        if record_locally and audio_buffer:
            await audio_buffer.start_recording()
        # Kick off the conversation.
        await tts.say(intro_message)
        # messages.append({"role": "system", "content": "Please introduce yourself to the user."})
        # await task.queue_frames([LLMMessagesFrame(messages)])

    # Register event handler for transcript updates
    @transcript.event_handler("on_transcript_update")
    async def on_transcript_update(processor, frame):
        await transcript_handler.on_transcript_update(processor, frame)

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        bot_logger.info("Client disconnected")

        # Stop audio recording if enabled
        if record_locally and audio_buffer:
            await audio_buffer.stop_recording()

        # close weaviate connection
        if call_config:
            if call_config.get("use_rag", False):
                await weaviate_client.close()
        else:
            bot_logger.error(f"call_config is null: {callback_call_id}")
        await cleanup_connection(
            callback_call_id,
            context_aggregator,
            transcript_handler,
            task,
            task_references,
            function_call_monitor,
            record_locally,
        )

    runner = PipelineRunner(handle_sigint=False)

    await runner.run(task)
