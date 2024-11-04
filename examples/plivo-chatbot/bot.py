import os
import sys
import aiohttp
import base64

from pipecat.frames.frames import EndFrame, LLMMessagesFrame, TTSSpeakFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.openai_llm_context import OpenAILLMContext
from pipecat.processors.aggregators.llm_response import (
    LLMAssistantResponseAggregator,
    LLMUserResponseAggregator,
)
from pipecat.transcriptions.language import Language
from pipecat.services.cartesia import CartesiaTTSService
from pipecat.services.elevenlabs import ElevenLabsTTSService
from pipecat.services.azure import AzureTTSService, AzureSTTService
from pipecat.services.openai import OpenAILLMService
from pipecat.services.deepgram import DeepgramSTTService
from deepgram import LiveOptions
from pipecat.transports.network.fastapi_websocket import (
    FastAPIWebsocketTransport,
    FastAPIWebsocketParams,
)
from pipecat.vad.silero import SileroVADAnalyzer
from pipecat.serializers.plivo import PlivoFrameSerializer
from pipecat.processors.user_idle_processor import UserIdleProcessor
from pipecat.processors.frame_processor import FrameDirection

from loguru import logger

from dotenv import load_dotenv

load_dotenv(override=True)

logger.remove(0)
logger.add(sys.stderr, level="DEBUG")


async def run_bot(websocket_client, call_id, stream_id, call_config=None):
    # Default configurations
    llm_model = "gpt-4o-mini"
    tts_provider = "azure"
    tts_voice = "en-US-SaraNeural"
    intro_message = "Hi there!"
    language = "en-IN"
    prompt = "You are a helpful LLM in an audio call. Your goal is to demonstrate your capabilities in a succinct way. Your output will be converted to audio so don't include special characters in your answers. Respond to what the user said in a creative and helpful way."
    stt_provider = "azure"
    # Override defaults with call_config if provided
    if call_config:
        print("Overrriding values")
        llm_model = call_config.get("llm_model", llm_model)
        tts_provider = call_config.get("tts_provider", tts_provider)
        tts_voice = call_config.get("voice", tts_voice)
        intro_message = call_config.get("intro_message", intro_message)
        prompt = call_config.get("prompt", prompt)
        language = call_config.get("language", language)
        stt_provider = call_config.get("stt_provider", stt_provider)
        if language.lower() == "hi-in":
            language = "hi"

    transport = FastAPIWebsocketTransport(
        websocket=websocket_client,
        params=FastAPIWebsocketParams(
            audio_out_enabled=True,
            add_wav_header=False,
            vad_enabled=True,
            vad_analyzer=SileroVADAnalyzer(),
            vad_audio_passthrough=True,
            serializer=PlivoFrameSerializer(stream_id),
        ),
    )

    llm = OpenAILLMService(api_key=os.getenv("OPENAI_API_KEY"), model=llm_model)

    if stt_provider == "deepgram":
        live_options = LiveOptions(
            model="nova-2",
            language="en",
            sample_rate=16000,
            encoding="linear16",
            channels=1,
            interim_results=True,
            smart_format=True,
            punctuate=True,
            profanity_filter=True,
            vad_events=False,
        )
        stt = DeepgramSTTService(
            api_key=os.getenv("DEEPGRAM_API_KEY"),
            live_options=live_options,
        )
    elif stt_provider == "azure":
        stt = AzureSTTService(
            api_key=os.getenv("AZURE_SPEECH_API_KEY"),
            region=os.getenv("AZURE_SPEECH_REGION"),
        )

    # tts = CartesiaTTSService(
    #     api_key=os.getenv("CARTESIA_API_KEY"),
    #     voice_id="79a125e8-cd45-4c13-8a67-188112f4dd22",  # British Lady
    # )
    if tts_provider == "azure":
        input_params = AzureTTSService.InputParams(language=Language(language))
        tts = AzureTTSService(
            api_key=os.getenv("AZURE_SPEECH_API_KEY"),
            region=os.getenv("AZURE_SPEECH_REGION"),
            voice=tts_voice,
            params=input_params,
        )
    elif tts_provider == "elevenlabs":
        # eleven_turbo_v2_5 / eleven_multilingual_v2
        tts_model = call_config.get("tts_model", "eleven_turbo_v2_5")
        input_params = ElevenLabsTTSService.InputParams(language=Language(language))
        tts = ElevenLabsTTSService(
            api_key=os.getenv("ELEVENLABS_API_KEY", ""),
            voice_id=tts_voice,
            params=input_params,
            model=tts_model,
        )
    else:
        input_params = CartesiaTTSService.InputParams(language=Language(language))
        tts_model = call_config.get("tts_model", "sonic-english")
        tts = CartesiaTTSService(
            api_key=os.getenv("CARTESIA_API_KEY"),
            voice_id=tts_voice,
            params=input_params,
            model=tts_model,
        )

    messages = [
        {
            "role": "system",
            "content": prompt,
        },
    ]

    # tma_in = LLMUserResponseAggregator(messages)
    # tma_out = LLMAssistantResponseAggregator(messages)

    # async def user_idle_callback(user_idle: UserIdleProcessor):
    #     # messages.append(
    #     #     {
    #     #         "role": "system",
    #     #         "content": "Ask the user if they are still there and try to prompt for some input, but be short.",
    #     #     }
    #     # )
    #     # await user_idle.push_frame(LLMMessagesFrame(messages))
    #     # await user_idle.push_frame(TTSSpeakFrame("Hi, are you still there?"))
    #     # await user_idle.push_frame(EndFrame()) This is not working
    #     try:
    #         # Inform Plivo to end the call
    #         async with aiohttp.ClientSession() as session:
    #             auth_id = os.getenv("PLIVO_AUTH_ID")
    #             auth_token = os.getenv("PLIVO_AUTH_TOKEN")

    #             # Create the Basic Auth token
    #             auth_string = f"{auth_id}:{auth_token}"
    #             auth_bytes = auth_string.encode("ascii")
    #             base64_bytes = base64.b64encode(auth_bytes)
    #             base64_auth = base64_bytes.decode("ascii")
    #             plivo_url = (
    #                 f"https://api.plivo.com/v1/Account/{auth_id}/Call/{call_id}/Stream/{stream_id}/"
    #             )
    #             headers = {
    #                 "Authorization": f"Basic {base64_auth}",
    #                 "Content-Type": "application/json",
    #             }
    #             print("Making call to Plivo URL to end call:", plivo_url)
    #             async with session.delete(plivo_url, headers=headers) as response:
    #                 if response.status == 204:
    #                     logger.info("Successfully informed Plivo to end the call.")
    #                 else:
    #                     logger.error(
    #                         f"Failed to end the call with Plivo. Status: {response.status}"
    #                     )
    #     except Exception as e:
    #         logger.error(f"Exception while trying to end the call with Plivo: {e}")
    #     try:
    #         await user_idle.cleanup()
    #     except Exception as e:
    #         logger.error(f"User idle cleanup error: {e}")
    #     # try:
    #     #     await websocket_client.close()
    #     # except Exception as e:
    #     #     logger.error("Websocket might be already closed")
    #     # user_idle.push_frame(EndFrame(), FrameDirection.UPSTREAM)
    #     # user_idle.push_frame(EndFrame(), FrameDirection.DOWNSTREAM)

    # user_idle = UserIdleProcessor(callback=user_idle_callback, timeout=20.0)

    context = OpenAILLMContext(messages)
    context_aggregator = llm.create_context_aggregator(context)

    pipeline = Pipeline(
        [
            transport.input(),  # Websocket input from client
            stt,  # Speech-To-Text
            # user_idle,
            context_aggregator.user(),
            llm,  # LLM
            tts,  # Text-To-Speech
            transport.output(),  # Websocket output to client
            context_aggregator.assistant(),
        ]
    )

    # pipeline = Pipeline(
    #     [
    #         transport.input(),  # Websocket input from client
    #         stt,  # Speech-To-Text
    #         user_idle,
    #         tma_in,  # User responses
    #         llm,  # LLM
    #         tts,  # Text-To-Speech
    #         transport.output(),  # Websocket output to client
    #         tma_out,  # LLM responses
    #     ]
    # )

    task = PipelineTask(pipeline, params=PipelineParams(allow_interruptions=True))

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info("New client connection")
        # Kick off the conversation.
        await tts.say(intro_message)
        # messages.append({"role": "system", "content": "Please introduce yourself to the user."})
        # await task.queue_frames([LLMMessagesFrame(messages)])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Client disconnected")
        await task.queue_frames([EndFrame()])

    runner = PipelineRunner(handle_sigint=False)

    await runner.run(task)
