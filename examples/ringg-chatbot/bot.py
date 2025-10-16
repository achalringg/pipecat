"""Plivo Chatbot Implementation.

This module sets up and runs the Plivo chatbot using various services and processors
from the Pipecat framework.
"""

# Standard Library Imports
import asyncio
import hashlib  # Added for hashing cache keys
import io  # Added for handling bytes as files
import time
from copy import deepcopy
from datetime import datetime, timezone
from typing import Optional

import aiohttp
import redis.asyncio as redis  # Added for Redis client type hinting
from botocore import serialize

# Third-Party Imports
from cache import cache
from dotenv import load_dotenv
from env_config import api_config
from loguru import logger
from rag.weaviate_script import get_weaviate_client
from starlette.websockets import WebSocket

# from utils.analyzer_pool import get_smart_turn_pool
from utils.background_audio import background_audio_manager
from utils.callbacks import end_callback, warning_callback
from utils.constants import (
    MONITOR_END_CALL_CALLED,
    MONITOR_TIME_LIMIT_MESSAGE_DELIVERED,
)
from utils.end_of_call_processor import EndOfCallNoticeProcessor
from utils.frames_monitor import BotSpeakingFrameMonitor
from utils.generic_functions.cleanup import cleanup_connection
from utils.generic_functions.common import (
    convert_tools_for_llm_provider,
    get_vad_params,
    is_arabic_present,
    tool_json_to_function_schema,
)
from utils.generic_functions.response_handler import response_formatters
from utils.llm import initialize_llm_service
from utils.llm_functions.call_transfer import call_transfer_handler, call_transfer_tool
from utils.llm_functions.dtmf_output import dtmf_output_handler, dtmf_output_tool  # Import DTMF
from utils.llm_functions.end_call_handler import end_call, end_call_function
from utils.llm_functions.generic_function import generic_function_handler
from utils.llm_functions.query_kb import query_knowledge_base
from utils.llm_functions.stay_on_line import stay_on_line_handler, stay_on_line_tool
from utils.llm_functions.switch_language import switch_language_handler, switch_language_tool
from utils.llm_functions.wait_for_dtmf import wait_for_dtmf_handler, wait_for_dtmf_tool
from utils.metrics_collector import create_metrics_collector
from utils.pipeline import (
    initialise_dtmf_input,
    initialize_filler_config,
    initialize_hold_detector,
    initialize_stt_mute_strategy,
    initialize_user_idle,
    initialize_voicemail_detector,
)
from utils.stay_on_line_processor import StayOnLineProcessor
from utils.stt import initialize_stt_service
from utils.tools import base_tools, rag_tool
from utils.transcript import TranscriptHandler, save_audio_to_file
from utils.tts import format_tts_text, initialize_tts_service, say_with_cache

from pipecat.adapters.schemas.tools_schema import ToolsSchema
from pipecat.audio.filters.pyrnn_local_filter import PyRnnNoiseLocalFilter
from pipecat.audio.turn.smart_turn.base_smart_turn import SmartTurnParams
from pipecat.audio.turn.smart_turn.fal_smart_turn import FalSmartTurnAnalyzer

# from pipecat.audio.turn.smart_turn.local_smart_turn_v2 import LocalSmartTurnAnalyzerV2
# from pipecat.transcriptions.language import Language # Moved to switch_language.py
from pipecat.audio.vad.silero import SileroVADAnalyzer

# First-Party Imports
from pipecat.frames.frames import (
    BotStoppedSpeakingFrame,
    Frame,
    MixerEnableFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.openai_llm_context import (
    OpenAILLMContext,
)
from pipecat.processors.audio.audio_buffer_processor import AudioBufferProcessor
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor

# Local Application Imports
from pipecat.processors.transcript_processor import TranscriptProcessor
from pipecat.serializers.asterisk import AsteriskFrameSerializer
from pipecat.serializers.convox import ConVoxFrameSerializer
from pipecat.serializers.exotel import ExotelFrameSerializer
from pipecat.serializers.plivo import PlivoFrameSerializer
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.transports.base_transport import TransportParams
from pipecat.transports.network.fastapi_websocket import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)

# Initialize Environment Variables
load_dotenv(override=True)

# Import Whisker debugger conditionally for local development only
whisker_observer = None
if api_config.ENABLE_WHISKER_DEBUG and api_config.ENVIRONMENT in ["development", "local"]:
    try:
        from pipecat_whisker import WhiskerObserver

        logger.info(f"Whisker debugger enabled on port {api_config.WHISKER_SERVER_PORT}")
    except ImportError:
        logger.warning("Whisker debugger requested but pipecat-ai-whisker not installed")
        WhiskerObserver = None

# sentry_sdk.init(
#     dsn=api_config.SENTRY_DSN,  # updated from os.getenv("SENTRY_DSN")
#     server_name=get_hostname(),
#     environment=api_config.ENVIRONMENT,  # updated from os.getenv("ENVIRONMENT")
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


def get_telephony_serialiser(provider, stream_id, call_id, codec=None, hangup_callback=None):
    if provider == "plivo":
        return PlivoFrameSerializer(
            stream_id=stream_id,
            call_id=call_id,
            auth_id=api_config.PLIVO_AUTH_ID,
            auth_token=api_config.PLIVO_AUTH_TOKEN,
            params=PlivoFrameSerializer.InputParams(auto_hang_up=True),
        )
    elif provider == "twilio":
        return TwilioFrameSerializer(
            stream_sid=stream_id,
            call_sid=call_id,
            account_sid=api_config.TWILIO_ACCOUNT_SID,
            auth_token=api_config.TWILIO_AUTH_TOKEN,
            params=TwilioFrameSerializer.InputParams(auto_hang_up=True),
        )
    elif provider == "exotel":
        return ExotelFrameSerializer(stream_sid=stream_id)
    elif provider == "asterisk":
        # Use codec if provided, otherwise default to pcmu
        logger.debug(f"Using codec: {codec}", call_id=call_id)
        telephony_encoding = codec or "pcmu"
        return AsteriskFrameSerializer(
            stream_id=stream_id,
            params=AsteriskFrameSerializer.InputParams(
                auto_hang_up=True, telephony_encoding=telephony_encoding
            ),
        )
    elif provider == "convox":
        # ConVox sends 16kHz audio
        return ConVoxFrameSerializer(
            stream_id=stream_id,
            call_id=call_id,
            params=ConVoxFrameSerializer.InputParams(convox_sample_rate=16000, auto_hang_up=True),
        )
    elif provider == "custom":
        return ExotelFrameSerializer(stream_sid=stream_id)
    elif provider == "smallwebrtc":
        # WebRTC doesn't need a frame serializer - it's handled by SmallWebRTCTransport
        return None


async def run_bot(
    websocket_client: WebSocket = None,
    call_id=None,
    stream_id=None,
    callback_call_id=None,
    call_config=None,
    redis_client: redis.Redis = None,  # Added redis_client parameter
    transport=None,  # Optional pre-created transport (for WebRTC)
):
    bot_logger = logger.bind(call_id=callback_call_id or call_id)

    log_config = {k: v for k, v in call_config.items() if k != "prompt"} if call_config else {}
    bot_logger.info(f"Call config: {log_config}")

    metrics_collector = create_metrics_collector(callback_call_id or call_id)
    bot_logger.info("Metrics collector initialized")

    # Track call timing
    call_start_time = datetime.now(timezone.utc)
    call_end_time = None
    call_duration = None

    # Default configurations
    llm_model = "gpt-4o-mini"
    llm_provider = "openai"  # Added llm_provider to config Groq
    tts_provider = "azure"
    voicemail_config = None
    call_hold_config = {"detect": False, "end_count": 3}
    tts_voice = "en-US-SaraNeural"
    intro_message = "Hi there!"
    language = "en-IN"
    additional_languages = []
    prompt = "You are a helpful LLM in an audio call. Your goal is to demonstrate your capabilities in a succinct way. Your output will be converted to audio so don't include special characters in your answers. Respond to what the user said in a creative and helpful way. When you feel the conversation has reached a natural conclusion, you can use the end_call function to end the call."
    stt_provider = "azure"
    stt_model = None  # Default STT model
    mute_during_intro = False
    mute_while_bot_speaking = False
    advanced_vad = True
    telephony_provider = "plivo"
    collection_name = api_config.WEAVIATE_COLLECTION_NAME
    kb_name_to_id_map = {}
    vocab = []  # Default to empty list
    idle_timeout_warning = 5
    idle_timeout_end = 10
    pre_query_phrases = []
    record_locally = False
    use_tts_cache = False  # Default for TTS caching
    vad_input = None  # Default VAD input
    # Override defaults with call_config if provided
    llm_temperature = 0.3

    function_call_monitor = list()
    # Configure background audio mixer if audio ID is provided
    background_mixer = None
    background_audio_config = None

    if call_config:
        bot_logger.debug("Overrriding values", call_config)
        stt_model = call_config.get("stt_model", None)
        pre_query_phrases = call_config.get("pre_query_response_phrases", pre_query_phrases)
        llm_model = call_config.get("llm_model", llm_model)
        llm_provider = call_config.get(
            "llm_provider", llm_provider
        )  # Getting llm_provider from config
        llm_temperature = call_config.get("llm_temperature", llm_temperature)
        tts_provider = call_config.get("tts_provider", tts_provider)
        tts_voice = call_config.get("voice", tts_voice)
        intro_message = call_config.get("intro_message") or intro_message

        # Check if we should record locally instead of using Plivo's recording
        record_locally = call_config.get("record", False)
        audio_buffer = None

        kb_name_to_id_map = call_config.get("kb_name_to_id_map", kb_name_to_id_map)
        collection_name = call_config.get("collection_name", collection_name)

        # Handle voicemail configuration - now using voicemail_config instead of voicemail_detect
        voicemail_config = call_config.get("voicemail", voicemail_config)

        call_hold_config = call_config.get("call_hold_config", call_hold_config)
        prompt = call_config.get("prompt", prompt)
        prompt += "\nNote: Today's date is : " + time.strftime("%d %B,%Y and day is %A.")

        # Create audio processor if we're recording locally
        if record_locally:
            audio_buffer = AudioBufferProcessor(
                buffer_size=0,  # Only trigger at end of recording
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
        dialect = call_config.get("dialect", None)  # Extract dialect parameter
        additional_languages = call_config.get("add_langs", additional_languages)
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
        vocab = call_config.get("vocab", [])  # Get vocab list, default to empty if not present
        use_tts_cache = call_config.get("use_tts_cache", use_tts_cache)  # Get TTS cache flag

        # End-of-call notice config (short keys, with backward-compat)
        timeout_msg_on = call_config.get("timeout_msg_on", False)
        timeout_texts = call_config.get("timeout_texts", {})
        timeout_msg_dur = int(call_config.get("timeout_msg_dur", 10))
        max_call_length = int(call_config.get("max_call_length", 240)) or 240

        noise_filter_config = call_config.get("noise_filter_config", {"filter_noise": False})
        if noise_filter_config.get("filter_noise", False):
            noise_filter_method = noise_filter_config.get("method", "pyrnn_filter")
            if noise_filter_method == "pyrnn_filter":
                bot_logger.info("Using pyrnn_filter for filtering of noise")
                noise_filter_obj = PyRnnNoiseLocalFilter(call_id=call_id or callback_call_id)
            else:
                bot_logger.info(
                    "No other noise filter method supported other than pyrnn_filter defaulting to that"
                )
                noise_filter_obj = PyRnnNoiseLocalFilter(call_id=call_id or callback_call_id)
        else:
            bot_logger.info("No noise filtering required")
            noise_filter_obj = None

        if call_config.get("background_audio_config"):
            background_audio_config = call_config.get("background_audio_config")
            background_mixer = background_audio_manager.create_mixer_from_audio_config(
                background_audio_config
            )
            if background_mixer:
                bot_logger.info(
                    f"Background audio enabled with audio ID: {background_audio_config['audio_id']}"
                )
            else:
                bot_logger.warning(
                    f"Failed to create background audio mixer for audio ID: {background_audio_config['audio_id']}"
                )
        else:
            bot_logger.info("No background audio ID provided, skipping background audio")

    # Check if smart turn should be enabled based on configuration
    enable_smart_turn = call_config.get("enable_smart_turn", False) if call_config else False

    # Detect if Arabic is present in primary or additional languages
    arabic_present = is_arabic_present(language, additional_languages)

    # Create the final_message_done_event for synchronization
    final_message_done_event = asyncio.Event()
    vad_params_speaking, vad_params_bot_silent = get_vad_params(
        advanced_vad, smart_turn_enabled=enable_smart_turn, vad_input=vad_input
    )
    bot_speaking_frame_monitor = BotSpeakingFrameMonitor(
        final_message_done_event, vad_params_bot_silent, vad_params_speaking
    )

    # Create VAD analyzer, select v2 model for Arabic if available
    vad_analyzer = (
        SileroVADAnalyzer(model_name="silero_vad_v2.onnx")
        if arabic_present
        else SileroVADAnalyzer()
    )

    # Get pre-warmed Smart Turn analyzer from pool if enabled
    # turn_analyzer = None
    # smart_turn_pool = get_smart_turn_pool()

    # if enable_smart_turn and smart_turn_pool and smart_turn_pool.is_ready:
    #     try:
    #         turn_analyzer = await smart_turn_pool.acquire()
    #         if turn_analyzer:
    #             bot_logger.info("Using pre-warmed Smart Turn V2 analyzer from pool")
    #         else:
    #             bot_logger.error(
    #                 "Smart Turn pool is empty - this should not happen with proper sizing"
    #             )
    #             # Don't fallback, this indicates a configuration or pool sizing issue
    #             turn_analyzer = None
    #     except Exception as e:
    #         bot_logger.error(f"Failed to acquire Smart Turn analyzer from pool: {e}")
    #         turn_analyzer = None
    # elif enable_smart_turn:
    #     bot_logger.warning("Smart Turn requested but pool not available or not ready")
    #     turn_analyzer = None

    # Create transcript processor and handler
    transcript = TranscriptProcessor()
    transcript_handler = TranscriptHandler(bot_logger)

    # Idempotency flag and lock for cleanup
    cleaning_up = False
    cleanup_lock = asyncio.Lock()

    # Configure turn analyzer based on enable_smart_turn setting
    turn_analyzer = None
    fal_session = None
    if enable_smart_turn:
        fal_session = aiohttp.ClientSession()
        turn_analyzer = FalSmartTurnAnalyzer(
            api_key=api_config.FAL_API_KEY,
            aiohttp_session=fal_session,
            params=SmartTurnParams(stop_secs=0.75, pre_speech_ms=0.0, max_duration_secs=8.0),
        )
        bot_logger.info("FalSmartTurnAnalyzer enabled for semantic turn detection")
    else:
        bot_logger.debug("Smart turn detection disabled")

    # Only create transport if not provided (for non-WebRTC cases)
    if transport is None:
        serializer = get_telephony_serialiser(
            telephony_provider, stream_id, call_id, call_config.get("codec")
        )
        transport = FastAPIWebsocketTransport(
            websocket=websocket_client,
            params=FastAPIWebsocketParams(
                audio_out_enabled=True,
                add_wav_header=False,
                audio_in_enabled=True,
                vad_analyzer=vad_analyzer,
                turn_analyzer=turn_analyzer,
                audio_in_passthrough=True,
                serializer=serializer,
                audio_out_mixer=background_mixer,
                # audio_out_sample_rate=16000 if tts_provider == "elevenlabs" else 24000,
                audio_in_filter=noise_filter_obj,
            ),
        )
    else:
        # For WebRTC, serializer is already None (as per get_telephony_serialiser)
        serializer = None

    # Initialize LLM service, passing Azure deployment and session_id for Vistaar if provided
    llm_kwargs = {
        "azure_deployment": call_config.get("azure_deployment") if call_config else None,
    }

    # For Vistaar LLM, pass the callback_call_id as session_id for context management
    if llm_provider == "vistaar":
        # en-us -> en
        vistaar_language = language.split("-")[0]
        llm_kwargs.update(
            {
                "session_id": callback_call_id,
                "source_lang": vistaar_language,
                "target_lang": vistaar_language,
                "base_url": api_config.VISTAAR_API_BASE_URL,
                "pre_query_response_phrases": pre_query_phrases,
            }
        )

    llm = initialize_llm_service(
        llm_provider=llm_provider,
        llm_model=llm_model,
        temperature=llm_temperature,
        **llm_kwargs,
    )
    bot_logger.info(f"LLM service initialized successfully: {llm_provider}/{llm_model}")

    async def _time_limit_end_call_cb():
        function_call_monitor.append(MONITOR_TIME_LIMIT_MESSAGE_DELIVERED)
        await end_call(
            telephony_provider,
            call_id,
            stream_id,
            websocket_client,
            callback_call_id,
            context_aggregator,
            transcript_handler,
            task,
            task_references,
            function_call_monitor,
            bot_logger,
            transport,
            record_locally,
        )

    stay_on_line_processor = None

    # In the run_bot function, before defining end_call_function
    task_references = []

    # --- Expert Tool Registration and Appending ---
    # Build a list of (tool_dict, tool_name, handler_func or None) tuples
    tool_candidates = []
    dedup_names = set()
    for t in deepcopy(base_tools):
        tool_candidates.append((t, t["name"], "end_call" if t["name"] == "end_call" else None))
        dedup_names.add(t["name"])

    # RAG tool
    if call_config and call_config.get("use_rag", False):
        tool_candidates.append((rag_tool, rag_tool["name"], "query_knowledge_base"))
        dedup_names.add(rag_tool["name"])

    # Switch language tool
    if "switch_language" in prompt:
        tool_candidates.append(
            (switch_language_tool, switch_language_tool["name"], "switch_language")
        )
        dedup_names.add(switch_language_tool["name"])

    # Call transfer tool
    if "call_transfer" in prompt:
        tool_candidates.append((call_transfer_tool, call_transfer_tool["name"], "call_transfer"))
        dedup_names.add(call_transfer_tool["name"])

    # DTMF output tool
    if "dtmf_output" in prompt:
        tool_candidates.append((dtmf_output_tool, dtmf_output_tool["name"], "dtmf_output"))
        dedup_names.add(dtmf_output_tool["name"])

    if "wait_for_dtmf" in prompt:
        tool_candidates.append((wait_for_dtmf_tool, wait_for_dtmf_tool["name"], "wait_for_dtmf"))
        dedup_names.add(wait_for_dtmf_tool["name"])

    # Stay on line tool
    if "stay_on_line" in prompt:
        tool_candidates.append((stay_on_line_tool, stay_on_line_tool["name"], "stay_on_line"))
        dedup_names.add(stay_on_line_tool["name"])
        stay_on_line_processor = StayOnLineProcessor(llm_provider=llm_provider)

    # Custom tools from call_config
    if call_config and call_config.get("tools"):
        for tool in call_config["tools"]:
            if tool["name"] not in dedup_names:
                tool_candidates.append((tool, tool["name"], "generic_function"))
                dedup_names.add(tool["name"])

    # Handler mapping
    handler_map = {
        "end_call": lambda fn, tool_call_id, args, llm, context, result_callback: end_call_function(
            fn,
            tool_call_id,
            args,
            llm,
            telephony_provider,
            call_id,
            stream_id,
            websocket_client,
            callback_call_id,
            context_aggregator,
            transcript_handler,
            task,
            task_references,
            bot_speaking_frame_monitor,
            final_message_done_event,
            function_call_monitor,
            bot_logger,
            transport,
        ),
        "query_knowledge_base": lambda fn,
        tool_call_id,
        args,
        llm,
        context,
        result_callback: query_knowledge_base(
            fn,
            tool_call_id,
            args,
            tts,
            pre_query_phrases,
            kb_name_to_id_map,
            weaviate_client,
            collection_name,
            result_callback,
            function_call_monitor,
            bot_logger,
        ),
        "switch_language": lambda fn,
        tool_call_id,
        args,
        llm_svc,
        context,
        result_callback: switch_language_handler(
            fn,
            tool_call_id,
            args,
            llm_svc,
            tts,
            tts_provider,
            context,
            result_callback,
            function_call_monitor,
            bot_logger,
        ),
        "call_transfer": lambda fn,
        tool_call_id,
        args,
        llm_svc,
        context,
        result_callback: call_transfer_handler(
            fn,
            tool_call_id,
            args,
            context,
            result_callback,
            telephony_provider,
            call_id,
            bot_logger,
            websocket_client,
            function_call_monitor,
        ),
        "dtmf_output": lambda fn,
        tool_call_id,
        args,
        llm_svc,
        context,
        result_callback: dtmf_output_handler(
            fn,
            tool_call_id,
            args,
            context,
            result_callback,
            telephony_provider,
            call_id,
            bot_logger,
            function_call_monitor,
        ),
        "generic_function": lambda fn,
        tool_call_id,
        args,
        llm,
        context,
        result_callback: generic_function_handler(
            fn,
            tool_call_id,
            args,
            llm,
            call_config,
            tts,
            pre_query_phrases,
            result_callback,
            cache,
            response_formatters,
            function_call_monitor,
            bot_logger,
        ),
        "wait_for_dtmf": lambda fn,
        tool_call_id,
        args,
        llm,
        context,
        result_callback: wait_for_dtmf_handler(
            fn,
            tool_call_id,
            args,
            llm,
            context,
            result_callback,
            call_config.get("dtmf_input", {}).get("timeout", 5.0),
            bot_logger,
        ),
        "stay_on_line": lambda fn,
        tool_call_id,
        args,
        llm,
        context,
        result_callback: stay_on_line_handler(
            fn,
            tool_call_id,
            args,
            llm,
            context,
            result_callback,
            function_call_monitor,
            stay_on_line_processor,
            bot_logger,
        ),
    }

    # Final tool list and registration
    all_tools = []
    for tool_dict, tool_name, handler_key in tool_candidates:
        all_tools.append(tool_dict)
        if handler_key:
            llm.register_function(tool_name, handler_map[handler_key])
    bot_logger.debug(f"Registered #tools: {len(all_tools)}")
    function_schemas = [tool_json_to_function_schema(tool) for tool in all_tools]
    bot_logger.debug(f"Function #schemas: {len(function_schemas)}")
    tools_schema = ToolsSchema(standard_tools=function_schemas)

    # Pass the extracted vocab list to initialize_stt_service
    stt = initialize_stt_service(
        stt_provider=stt_provider,
        language=language,
        stt_model=stt_model,
        additional_languages=additional_languages,
        logger=bot_logger,
        record_locally=record_locally,
        vocab=vocab,
    )
    use_v2_key = call_config.get("use_elevenlabs_v2_key", False) if call_config else False
    if use_v2_key:
        elevenlabs_api_key = api_config.ELEVENLABS_API_KEY_V2
        bot_logger.info("Using Elevenlabs V2 API key")
    else:
        elevenlabs_api_key = api_config.ELEVENLABS_API_KEY
        bot_logger.info("Using default Elevenlabs API key")

    tts = initialize_tts_service(
        tts_provider=tts_provider,
        language=language,
        voice=tts_voice,
        # Pass dialect-aware formatter with correct signature
        text_formatter=lambda text, lang_code: format_tts_text(text, lang_code, dialect=dialect),
        azure_api_key=api_config.AZURE_SPEECH_API_KEY,
        azure_region=api_config.AZURE_SPEECH_REGION,
        elevenlabs_api_key=elevenlabs_api_key,
        google_credentials_path="creds.json",  # Pass the relative path for Google creds
        deepgram_api_key=api_config.DEEPGRAM_API_KEY,
        cartesia_api_key=api_config.CARTESIA_API_KEY,
        sarvam_api_key=api_config.SARVAM_API_KEY,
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

    # if llm_provider == "google":
    #     context = OpenAILLMContext(messages, tools)
    #     context = GoogleLLMContext.upgrade_to_google(context)
    # else:
    context = OpenAILLMContext(messages, tools_schema)

    # Add call_id and stream_id to context for end_call function
    context.call_id = call_id
    context.stream_id = stream_id
    context_aggregator = llm.create_context_aggregator(context)

    user_idle = initialize_user_idle(
        idle_timeout_warning,
        idle_timeout_end,
        lambda idle_proc: end_callback(
            idle_proc,
            telephony_provider,
            call_id,
            stream_id,
            websocket_client,
            callback_call_id,
            context_aggregator,
            transcript_handler,
            task,
            task_references,
            function_call_monitor,
            bot_logger,
            transport,
            record_locally,
            "user_idle_time_exceeded",
        ),
        lambda idle_proc: warning_callback(
            idle_proc, user_idle, context, function_call_monitor, llm_provider, bot_logger
        ),
    )

    pipeline_steps = [
        transport.input(),  # Websocket input from client
        user_idle,
    ]

    initialize_stt_mute_strategy(mute_during_intro, mute_while_bot_speaking, pipeline_steps)
    pipeline_steps.extend(
        [
            stt,
        ]
    )
    initialize_voicemail_detector(
        mute_during_intro,
        mute_while_bot_speaking,
        voicemail_config,
        pipeline_steps,
        vad_params_bot_silent,
        lambda idle_proc: end_callback(
            idle_proc,
            telephony_provider,
            call_id,
            stream_id,
            websocket_client,
            callback_call_id,
            context_aggregator,
            transcript_handler,
            task,
            task_references,
            function_call_monitor,
            bot_logger,
            transport,
            record_locally,
            None,
        ),
        function_call_monitor,
    )
    initialize_hold_detector(
        call_hold_config,
        lambda idle_proc: end_callback(
            idle_proc,
            telephony_provider,
            call_id,
            stream_id,
            websocket_client,
            callback_call_id,
            context_aggregator,
            transcript_handler,
            task,
            task_references,
            function_call_monitor,
            bot_logger,
            transport,
            record_locally,
            "user_put_on_hold",
        ),
        pipeline_steps,
    )
    initialize_filler_config(call_config, transport, tts_voice, language, pipeline_steps)
    if stay_on_line_processor:
        pipeline_steps.append(stay_on_line_processor)
    initialise_dtmf_input(call_config, pipeline_steps)

    # Build optional end-of-call notice processor
    end_notice = None
    if call_config and timeout_msg_on and isinstance(timeout_texts, dict) and timeout_texts:
        # Build allowed language set from config language + add_langs (2-letter bases)
        allowed_langs: set[str] = set()
        if isinstance(language, str) and language:
            allowed_langs.add(language.split("-")[0].split("_")[0].lower())
        if isinstance(additional_languages, list):
            for l in additional_languages:
                if isinstance(l, str) and l:
                    allowed_langs.add(l.split("-")[0].split("_")[0].lower())

        end_notice = EndOfCallNoticeProcessor(
            enabled=True,
            end_texts=timeout_texts,
            lead_secs=timeout_msg_dur,
            max_call_length=max_call_length,
            end_call_cb=_time_limit_end_call_cb,
            skip_cb=lambda: MONITOR_END_CALL_CALLED in function_call_monitor,
            allowed_langs=allowed_langs,
        )

    # Order matters: place end_notice between llm and tts so TTSSpeakFrame goes to TTS,
    # and BotSpeakingFrame (from output) can travel upstream through TTS to reach it.
    mid_stage = [llm, tts]
    if end_notice:
        mid_stage.insert(1, end_notice)

    pipeline_steps.extend(
        [
            transcript.user(),
            context_aggregator.user(),
            *mid_stage,
            bot_speaking_frame_monitor,
            transport.output(),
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

    # Initialize Whisker observer if enabled
    observers = []
    if (
        api_config.ENABLE_WHISKER_DEBUG
        and api_config.ENVIRONMENT in ["development", "local"]
        and WhiskerObserver is not None
    ):
        try:
            whisker_observer = WhiskerObserver(pipeline, port=api_config.WHISKER_SERVER_PORT)
            observers.append(whisker_observer)
            bot_logger.info(f"Whisker debugger initialized for call {callback_call_id or call_id}")
        except Exception as e:
            bot_logger.error(f"Failed to initialize Whisker observer: {e}")

    audio_in_sample_rate = 16000 if telephony_provider in ["convox", "smallwebrtc"] else 8000
    audio_out_sample_rate = 16000 if telephony_provider in ["convox", "smallwebrtc"] else 8000
    if stt_provider == "speechmatics" or enable_smart_turn:
        audio_in_sample_rate = 16000

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            allow_interruptions=True,
            enable_metrics=True,
            audio_in_sample_rate=audio_in_sample_rate,
            audio_out_sample_rate=audio_out_sample_rate,
            start_metadata={
                "voicemail_detect": voicemail_config.get("detect", False)
                if voicemail_config
                else False,
                "call_id": callback_call_id or call_id,
            },
        ),
        conversation_id=str(callback_call_id or call_id),
        observers=observers,
    )

    # Add metrics collector as observer to capture metrics frames
    task.add_observer(metrics_collector)

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        bot_logger.info("New client connection")
        # Start recording if enabled
        if record_locally and audio_buffer:
            await audio_buffer.start_recording()

        # Start background audio if audio ID is provided
        if background_mixer and background_audio_config:
            bot_logger.info(
                f"Starting background audio with audio ID: {background_audio_config['audio_id']}"
            )
            # Enable the mixer
            await task.queue_frame(MixerEnableFrame(True))

        # Kick off the conversation, using cache if enabled/available
        # Pass the transport object to the cache function

        await say_with_cache(
            task,
            tts,
            redis_client,
            use_tts_cache,
            intro_message,
            transport,
            bot_logger,
        )

        # messages.append({"role": "system", "content": "Please introduce yourself to the user."})
        # await task.queue_frames([LLMMessagesFrame(messages)])

    # Register event handler for transcript updates
    @transcript.event_handler("on_transcript_update")
    async def on_transcript_update(processor, frame):
        await transcript_handler.on_transcript_update(processor, frame)

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        nonlocal cleaning_up, call_end_time, call_duration
        async with cleanup_lock:
            if cleaning_up:
                bot_logger.info("Cleanup already performed, skipping.")
                return
            cleaning_up = True

        bot_logger.info("Client disconnected, performing cleanup.")

        # No-op: End-of-call notice processor will clean itself up on Cancel/End

        # Release Smart Turn analyzer back to pool if used
        # if smart_turn_pool and turn_analyzer:
        #     try:
        #         await smart_turn_pool.release(turn_analyzer)
        #         bot_logger.debug("Released Smart Turn analyzer back to pool")
        #     except Exception as e:
        #         bot_logger.error(f"Failed to release Smart Turn analyzer: {e}")

        # Calculate call end time and duration
        call_end_time = datetime.now(timezone.utc)
        call_duration = (call_end_time - call_start_time).total_seconds()

        # Stop audio recording if enabled
        try:
            if record_locally and audio_buffer:
                await audio_buffer.stop_recording()
        except Exception as e:
            bot_logger.error(f"Error stopping audio recording: {e}")

        # close weaviate connection
        try:
            if call_config and call_config.get("user_rag", False):
                if weaviate_client:
                    await weaviate_client.close()
        except Exception as e:
            bot_logger.error(f"Error closing Weaviate connection: {e}")

        # Close FAL session if it was created
        if fal_session:
            try:
                await fal_session.close()
                bot_logger.debug("Closed FAL aiohttp session")
            except Exception as e:
                bot_logger.error(f"Error closing FAL session: {e}")

        telephony_provider = call_config.get("telephony_provider")

        await cleanup_connection(
            callback_call_id,
            call_id,
            context_aggregator,
            transcript_handler,
            task,
            task_references,
            function_call_monitor,
            bot_logger,
            record_locally,
            telephony_provider,
            call_duration,
        )

    runner = PipelineRunner(handle_sigint=False)

    await runner.run(task)


async def run_bot_webrtc(
    webrtc_connection,  # Remove type hint to avoid import issues
    call_id: str,
    call_config: dict = None,
    redis_client: redis.Redis = None,
):
    """WebRTC wrapper for run_bot - minimal code duplication"""

    # Import SmallWebRTC conditionally to avoid breaking production
    try:
        from pipecat.transports.network.small_webrtc import SmallWebRTCTransport
    except ImportError:
        raise ImportError(
            "SmallWebRTC not available. Install with: pip install 'pipecat-ai[smallwebrtc]'"
        )

    # Determine Arabic usage from call_config if provided
    arabic_present = False
    try:
        if call_config:
            arabic_present = is_arabic_present(
                call_config.get("language"), call_config.get("add_langs", [])
            )
    except Exception:
        arabic_present = False

    # Create SmallWebRTC transport
    transport = SmallWebRTCTransport(
        webrtc_connection=webrtc_connection,
        params=TransportParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            vad_analyzer=(
                SileroVADAnalyzer(model_name="silero_vad_v2.onnx")
                if arabic_present
                else SileroVADAnalyzer()
            ),
        ),
    )

    # Set WebRTC defaults
    if not call_config:
        call_config = {}
    call_config.setdefault("telephony_provider", "smallwebrtc")

    # Call existing run_bot with WebRTC transport
    await run_bot(
        websocket_client=None,  # Not needed for WebRTC
        call_id=call_id,
        stream_id=f"webrtc_{call_id}",
        callback_call_id=call_id,
        call_config=call_config,
        redis_client=redis_client,
        transport=transport,  # Pass the WebRTC transport
    )
