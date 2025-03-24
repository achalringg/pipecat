"""Plivo Chatbot Implementation.

This module sets up and runs the Plivo chatbot using various services and processors
from the Pipecat framework.
"""

# Standard Library Imports
import asyncio
import random
import sys
import time
from typing import Union

# Third-Party Imports
import aiohttp
from backchannel import BackchannelProcessor
from cache import cache
from dotenv import load_dotenv
from env_config import api_config
from hold_detector import HoldDetector
from loguru import logger
from rag.weaviate_script import get_weaviate_client
from starlette.websockets import WebSocket
from utils.frames_monitor import BotSpeakingFrameMonitor
from utils.generic_functions.cleanup import cleanup_connection
from utils.generic_functions.common import (
    convert_tools_for_llm_provider,
    get_vad_params,
)
from utils.generic_functions.response_handler import response_formatters
from utils.llm import initialize_llm_service
from utils.llm_functions.end_call import end_call, end_call_function
from utils.llm_functions.generic_function import generic_function_handler
from utils.llm_functions.query_kb import query_knowledge_base
from utils.stt import initialize_stt_service
from utils.tools import base_tools
from utils.transcript import TranscriptHandler
from utils.tts import format_tts_text, initialize_tts_service
from voicemail_detector import VoicemailDetector

# First-Party Imports
from pipecat.frames.frames import (
    BotSpeakingFrame,
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    Frame,
    LLMMessagesFrame,
    VADParamsUpdateFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.openai_llm_context import (
    OpenAILLMContext,
)
from pipecat.processors.filters.stt_mute_filter import (
    STTMuteConfig,
    STTMuteFilter,
    STTMuteStrategy,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor

# Local Application Imports
from pipecat.processors.transcript_processor import TranscriptProcessor
from pipecat.processors.two_stage_user_idle_processor import TwoStageUserIdleProcessor
from pipecat.processors.user_idle_processor import UserIdleProcessor
from pipecat.serializers.exotel import ExotelFrameSerializer
from pipecat.serializers.plivo import PlivoFrameSerializer
from pipecat.transports.network.fastapi_websocket import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)
from pipecat.vad.silero import SileroVADAnalyzer

# Initialize Environment Variables
load_dotenv(override=True)

# sentry_sdk.init(
#     dsn=os.getenv("SENTRY_DSN"),
#     server_name=get_hostname(),
#     environment=os.getenv("ENVIRONMENT"),
#     sample_rate=0.5,
# )

logger.remove(0)
logger.add(sys.stderr, level="DEBUG")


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
        return PlivoFrameSerializer(stream_id=stream_id)
    elif provider == "exotel":
        return ExotelFrameSerializer(stream_sid=stream_id)
    elif provider == "custom":
        return ExotelFrameSerializer(stream_sid=stream_id)


# Define BotSpeakingFrameMonitor


async def run_bot(
    websocket_client: WebSocket, call_id, stream_id, callback_call_id, call_config=None
):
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
    collection_name = api_config.WEAVIATE_COLLECTION_NAME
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
    if call_config:
        logger.debug("Overrriding values", call_config)
        pre_query_phrases = call_config.get("pre_query_response_phrases", pre_query_phrases)
        llm_model = call_config.get("llm_model", llm_model)
        llm_provider = call_config.get(
            "llm_provider", llm_provider
        )  # Getting llm_provider from config
        tts_provider = call_config.get("tts_provider", tts_provider)
        tts_voice = call_config.get("voice", tts_voice)
        intro_message = call_config.get("intro_message") or intro_message

        kb_name_to_id_map = call_config.get("kb_name_to_id_map", kb_name_to_id_map)
        collection_name = call_config.get("collection_name", collection_name)
        voicemail_detect = call_config.get("voicemail_detect", voicemail_detect)
        call_hold_config = call_config.get("call_hold_config", call_hold_config)
        prompt = call_config.get("prompt", prompt)
        prompt += "\nNote: Today's date is : " + time.strftime("%d %B,%Y and day is %A.")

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

    # Create the final_message_done_event for synchronization
    final_message_done_event = asyncio.Event()
    vad_params_speaking, vad_params_bot_silent = get_vad_params(advanced_vad)
    bot_speaking_frame_monitor = BotSpeakingFrameMonitor(
        final_message_done_event, vad_params_bot_silent, vad_params_speaking
    )

    # Create transcript processor and handler
    transcript = TranscriptProcessor()
    transcript_handler = TranscriptHandler()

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

    llm = initialize_llm_service(llm_provider=llm_provider, llm_model=llm_model)

    # In the run_bot function, before defining end_call_function
    task_references = []

    # Register the end_call function
    llm.register_function(
        "end_call",
        lambda fn, tool_call_id, args, llm, context, result_callback: end_call_function(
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
            logger,
        ),
    )

    if call_config and call_config.get("use_rag", False):
        llm.register_function(
            "query_knowledge_base",
            lambda fn, tool_call_id, args, llm, context, result_callback: query_knowledge_base(
                fn,
                tool_call_id,
                args,
                tts,
                pre_query_phrases,
                kb_name_to_id_map,
                weaviate_client,
                collection_name,
                result_callback,
            ),
        )

    if call_config and call_config.get("tools"):
        for tool in call_config.get("tools"):
            if tool["name"] != "end_call":  # Avoid duplicate registration
                llm.register_function(
                    tool["name"],
                    lambda fn,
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
                    ),
                )
                base_tools.append(tool)

    # Convert to provider-specific format
    tools = convert_tools_for_llm_provider(base_tools, llm_provider)

    stt = initialize_stt_service(stt_provider=stt_provider, language=language, logger=logger)

    tts = initialize_tts_service(
        tts_provider=tts_provider,
        language=language,
        voice=tts_voice,
        text_formatter=lambda text: format_tts_text(text, language),
        azure_api_key=api_config.AZURE_SPEECH_API_KEY,
        azure_region=api_config.AZURE_SPEECH_REGION,
        elevenlabs_api_key=api_config.ELEVENLABS_API_KEY,
        google_credentials_path="creds.json",
        deepgram_api_key=api_config.DEEPGRAM_API_KEY,
        cartesia_api_key=api_config.CARTESIA_API_KEY,
        tts_model=call_config.get(
            "tts_model", "sonic-2" if tts_provider == "cartesia" else "eleven_turbo_v2_5"
        ),
    )

    messages = [
        {
            "role": "system",
            "content": prompt,
        },
        {"role": "assistant", "content": intro_message},
    ]

    async def warning_callback(idle_processor: TwoStageUserIdleProcessor):
        logger.debug("Idle warning: asking the user if they are present.")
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
        logger.debug("Ending call")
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
            logger=logger,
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

    pipeline_steps.extend(
        [
            transcript.user(),
            user_idle,
            context_aggregator.user(),
            llm,  # LLM
            tts,  # Text-To-Speech
            bot_speaking_frame_monitor,  # Add BotSpeakingFrameMonitor here
            transport.output(),  # Websocket output to client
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
            start_metadata={"voicemail_detect": voicemail_detect},
        ),
    )

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info("New client connection")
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
        logger.info("Client disconnected")

        # close weaviate connection
        if call_config and call_config.get("user_rag", False):
            await weaviate_client.close()
        else:
            logger.error(f"call_config value: {callback_call_id}")
        await cleanup_connection(
            callback_call_id, context_aggregator, transcript_handler, task, task_references, logger
        )

    runner = PipelineRunner(handle_sigint=False)

    await runner.run(task)
