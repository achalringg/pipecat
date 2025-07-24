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

import redis.asyncio as redis  # Added for Redis client type hinting

# Third-Party Imports
from cache import cache
from dotenv import load_dotenv
from env_config import api_config
from loguru import logger
from rag.weaviate_script import get_weaviate_client
from starlette.websockets import WebSocket
from utils.callbacks import end_callback, warning_callback
from utils.frames_monitor import BotSpeakingFrameMonitor
from utils.generic_functions.cleanup import cleanup_connection
from utils.generic_functions.common import (
    convert_tools_for_llm_provider,
    get_vad_params,
    tool_json_to_function_schema,
)
from utils.generic_functions.response_handler import response_formatters
from utils.llm import initialize_llm_service
from utils.llm_functions.call_transfer import call_transfer_handler, call_transfer_tool
from utils.llm_functions.dtmf_output import dtmf_output_handler, dtmf_output_tool  # Import DTMF
from utils.llm_functions.end_call_handler import end_call_function
from utils.llm_functions.generic_function import generic_function_handler
from utils.llm_functions.query_kb import query_knowledge_base
from utils.llm_functions.switch_language import switch_language_handler, switch_language_tool
from utils.llm_functions.wait_for_dtmf import wait_for_dtmf_handler, wait_for_dtmf_tool
from utils.pipeline import (
    initialise_dtmf_input,
    initialize_filler_config,
    initialize_hold_detector,
    initialize_stt_mute_strategy,
    initialize_user_idle,
    initialize_voicemail_detector,
)
from utils.stt import initialize_stt_service
from utils.tools import base_tools, rag_tool
from utils.transcript import TranscriptHandler, save_audio_to_file
from utils.tts import format_tts_text, initialize_tts_service, say_with_cache

from pipecat.adapters.schemas.tools_schema import ToolsSchema

# from pipecat.transcriptions.language import Language # Moved to switch_language.py
from pipecat.audio.vad.silero import SileroVADAnalyzer

# First-Party Imports
from pipecat.frames.frames import (
    BotStoppedSpeakingFrame,
    Frame,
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

# Import serializers directly to avoid __init__.py issues
try:
    from pipecat.serializers.convox import ConVoxFrameSerializer
except ImportError:
    # ConVox serializer not available in installed package, use local version
    try:
        from convox_serializer import ConVoxFrameSerializer
    except ImportError:
        ConVoxFrameSerializer = None

from pipecat.serializers.exotel import ExotelFrameSerializer
from pipecat.serializers.plivo import PlivoFrameSerializer
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.transports.network.fastapi_websocket import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)

# Initialize Environment Variables
load_dotenv(override=True)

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


def get_telephony_serialiser(provider, stream_id):
    if provider == "plivo":
        return PlivoFrameSerializer(
            stream_id=stream_id, params=PlivoFrameSerializer.InputParams(auto_hang_up=False)
        )
    elif provider == "twilio":
        return TwilioFrameSerializer(
            stream_sid=stream_id, params=TwilioFrameSerializer.InputParams(auto_hang_up=False)
        )
    elif provider == "exotel":
        return ExotelFrameSerializer(stream_sid=stream_id)
    elif provider == "convox":
        if ConVoxFrameSerializer is None:
            raise ValueError(
                "ConVox serializer is not available. Please add the ConVox serializer to your pipecat installation."
            )
        # ConVox sends 16kHz audio according to the logs
        return ConVoxFrameSerializer(
            stream_id=stream_id, 
            params=ConVoxFrameSerializer.InputParams(
                convox_sample_rate=16000,  # Match ConVox's actual sample rate
                auto_hang_up=False
            )
        )
    elif provider == "custom":
        return ExotelFrameSerializer(stream_sid=stream_id)


async def run_bot(
    websocket_client: WebSocket,
    call_id,
    stream_id,
    callback_call_id,
    call_config=None,
    redis_client: redis.Redis = None,  # Added redis_client parameter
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
    additional_languages = []
    prompt = "You are a helpful LLM in an audio call. Your goal is to demonstrate your capabilities in a succinct way. Your output will be converted to audio so don't include special characters in your answers. Respond to what the user said in a creative and helpful way. When you feel the conversation has reached a natural conclusion, you can use the end_call function to end the call."
    bot_logger.info(f"🎤 BOT INIT: Default intro message set: '{intro_message}'")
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

    function_call_monitor = list()

    if call_config:
        bot_logger.debug("Overrriding values", call_config)
        stt_model = call_config.get("stt_model", None)
        pre_query_phrases = call_config.get("pre_query_response_phrases", pre_query_phrases)
        llm_model = call_config.get("llm_model", llm_model)
        llm_provider = call_config.get(
            "llm_provider", llm_provider
        )  # Getting llm_provider from config
        tts_provider = call_config.get("tts_provider", tts_provider)
        tts_voice = call_config.get("voice", tts_voice)
        new_intro_message = call_config.get("intro_message") or intro_message
        if new_intro_message != intro_message:
            bot_logger.info(
                f"🎤 BOT INIT: Intro message overridden from call_config: '{new_intro_message}'"
            )
        intro_message = new_intro_message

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
        additional_languages = call_config.get("add_langs", additional_languages)
        stt_provider = call_config.get("stt_provider", stt_provider)
        original_mute_during_intro = call_config.get("mute_during_intro", mute_during_intro)
        mute_during_intro = False  # Force disable muting during intro for debugging
        bot_logger.info(
            f"🎤 BOT CONFIG: Original mute_during_intro: {original_mute_during_intro}, overridden to: {mute_during_intro}"
        )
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

    # Create the final_message_done_event for synchronization
    final_message_done_event = asyncio.Event()
    vad_params_speaking, vad_params_bot_silent = get_vad_params(advanced_vad, vad_input)
    bot_speaking_frame_monitor = BotSpeakingFrameMonitor(
        final_message_done_event, vad_params_bot_silent, vad_params_speaking
    )

    # Create transcript processor and handler
    transcript = TranscriptProcessor()
    transcript_handler = TranscriptHandler(bot_logger)

    # Idempotency flag and lock for cleanup
    cleaning_up = False
    cleanup_lock = asyncio.Lock()

    # Configure transport with proper sample rates for ConVox
    transport_sample_rate = 16000 if telephony_provider == "convox" else (16000 if tts_provider == "elevenlabs" else 24000)
    
    transport = FastAPIWebsocketTransport(
        websocket=websocket_client,
        params=FastAPIWebsocketParams(
            audio_out_enabled=True,
            add_wav_header=False,
            vad_enabled=True,
            vad_analyzer=SileroVADAnalyzer(),
            audio_in_passthrough=True,
            serializer=get_telephony_serialiser(telephony_provider, stream_id),
            audio_out_sample_rate=transport_sample_rate,
            # audio_in_filter=NoisereduceFilter(),
        ),
    )
    bot_logger.info(
        f"🔗 TRANSPORT: Configured WebSocket transport with {transport_sample_rate}Hz output sample rate for {telephony_provider}"
    )

    # Initialize LLM service, passing Azure deployment if provided
    llm = initialize_llm_service(
        llm_provider=llm_provider,
        llm_model=llm_model,
        azure_deployment=call_config.get("azure_deployment") if call_config else None,
    )
    bot_logger.info(f"🧠 LLM INIT: Initialized {llm_provider} LLM with model {llm_model}")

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
            None,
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
    bot_logger.info(
        f"🎙️ STT INIT: Initialized {stt_provider} STT for language {language}"
        + (f" with model {stt_model}" if stt_model else "")
    )

    tts = initialize_tts_service(
        tts_provider=tts_provider,
        language=language,
        voice=tts_voice,
        # Pass the function directly, the base TTSService will call it with dynamic lang_code
        text_formatter=format_tts_text,
        azure_api_key=api_config.AZURE_SPEECH_API_KEY,
        azure_region=api_config.AZURE_SPEECH_REGION,
        elevenlabs_api_key=api_config.ELEVENLABS_API_KEY,
        google_credentials_path="creds.json",  # Pass the relative path for Google creds
        deepgram_api_key=api_config.DEEPGRAM_API_KEY,
        cartesia_api_key=api_config.CARTESIA_API_KEY,
        tts_model=call_config.get(
            "tts_model", "sonic-2" if tts_provider == "cartesia" else "eleven_turbo_v2_5"
        ),
        voice_config=call_config.get("voice_config", {}),
    )
    bot_logger.info(
        f"🔊 TTS INIT: Initialized {tts_provider} TTS with voice {tts_voice} for language {language}"
    )

    # Wrap TTS with debugging
    original_say = tts.say

    async def debug_say(text):
        bot_logger.info(f"🔊 TTS CALL: say() called with text: '{text}'")
        result = await original_say(text)
        bot_logger.info(f"🔊 TTS CALL: say() completed")
        return result

    tts.say = debug_say

    # Test TTS methods available
    bot_logger.info(
        f"🔊 TTS TEST: Available TTS methods: {[method for method in dir(tts) if not method.startswith('_')]}"
    )

    # Test TTS immediately after initialization
    bot_logger.info("🔊 TTS TEST: Testing TTS service with say() method...")
    try:
        # Just test the say method since synthesize doesn't exist
        bot_logger.info(
            "🔊 TTS TEST: TTS service initialized successfully - will test during intro message"
        )
    except Exception as e:
        bot_logger.error(f"🔊 TTS TEST: TTS error: {e}")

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

    pipeline_steps = [
        transport.input(),  # Websocket input from client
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
        voicemail_detect,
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
            None,
            record_locally,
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
            None,
            record_locally,
        ),
        pipeline_steps,
    )
    initialize_filler_config(call_config, transport, tts_voice, language, pipeline_steps)
    initialise_dtmf_input(call_config, pipeline_steps)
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
            None,
            record_locally,
        ),
        lambda idle_proc: warning_callback(
            idle_proc, user_idle, context, function_call_monitor, bot_logger
        ),
    )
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
    bot_logger.info(f"🔗 PIPELINE: Created pipeline with {len(pipeline_steps)} steps")

    # Use ConVox sample rate for audio processing  
    convox_sample_rate = 16000 if telephony_provider == "convox" else 8000
    
    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            allow_interruptions=True,
            enable_metrics=True,
            audio_in_sample_rate=convox_sample_rate,
            audio_out_sample_rate=convox_sample_rate,
            start_metadata={
                "voicemail_detect": voicemail_detect,
                "call_id": callback_call_id or call_id,
            },
        ),
        conversation_id=str(callback_call_id or call_id),
    )
    bot_logger.info(
        f"🔗 PIPELINE: Using {convox_sample_rate}Hz sample rate for {telephony_provider} provider"
    )
    bot_logger.info(f"🔗 PIPELINE: Pipeline task created for call {callback_call_id or call_id}")

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        bot_logger.info("🔗 BOT CONNECTION: New client connected")
        # Start recording if enabled
        if record_locally and audio_buffer:
            await audio_buffer.start_recording()
        # Kick off the conversation, using cache if enabled/available
        # Pass the transport object to the cache function
        bot_logger.info(
            f"🎤 BOT INTRO: Playing intro message: '{intro_message}' (TTS provider: {tts_provider}, voice: {tts_voice})"
        )

        # Use the original TTS cache approach which works with the pipeline
        bot_logger.info(f"🎤 BOT INTRO: mute_during_intro setting: {mute_during_intro}")
        await say_with_cache(
            tts,
            redis_client,
            use_tts_cache,
            intro_message,
            transport,
            bot_logger,
        )

        bot_logger.info("🎤 BOT INTRO: Intro message TTS processing completed")
        # messages.append({"role": "system", "content": "Please introduce yourself to the user."})
        # await task.queue_frames([LLMMessagesFrame(messages)])

    # Register event handler for transcript updates
    @transcript.event_handler("on_transcript_update")
    async def on_transcript_update(processor, frame):
        # Log transcript updates to track STT processing
        if hasattr(frame, "text") and frame.text:
            if hasattr(frame, "participant") and frame.participant == "user":
                bot_logger.info(f"🎙️ STT OUTPUT: User said: '{frame.text}'")
            elif hasattr(frame, "participant") and frame.participant == "assistant":
                bot_logger.info(f"🧠 LLM OUTPUT → 🔊 TTS INPUT: Assistant response: '{frame.text}'")
        await transcript_handler.on_transcript_update(processor, frame)

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        nonlocal cleaning_up
        async with cleanup_lock:
            if cleaning_up:
                bot_logger.info("Cleanup already performed, skipping.")
                return
            cleaning_up = True

        bot_logger.info("Client disconnected, performing cleanup.")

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

        await cleanup_connection(
            callback_call_id,
            context_aggregator,
            transcript_handler,
            task,
            task_references,
            function_call_monitor,
            bot_logger,
            record_locally,
        )

    runner = PipelineRunner(handle_sigint=False)

    bot_logger.info("🚀 PIPELINE: Starting pipeline runner...")
    await runner.run(task)
    bot_logger.info("🛑 PIPELINE: Pipeline runner stopped")
