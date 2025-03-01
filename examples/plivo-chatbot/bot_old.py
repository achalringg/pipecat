import os
import sys
import aiohttp
import base64
import asyncio
from pipecat.frames.frames import (
    EndFrame,
    LLMMessagesFrame,
    TTSSpeakFrame,
    EndTaskFrame,
    TextFrame,
    TTSStoppedFrame,
    BotStoppedSpeakingFrame,
    Frame,
)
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
from pipecat.services.deepgram import DeepgramSTTService, DeepgramTTSService
from deepgram import LiveOptions
from pipecat.transports.network.fastapi_websocket import (
    FastAPIWebsocketTransport,
    FastAPIWebsocketParams,
)
from pipecat.vad.silero import SileroVADAnalyzer
from pipecat.serializers.plivo import PlivoFrameSerializer
from pipecat.processors.user_idle_processor import UserIdleProcessor
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor

from loguru import logger
from openai.types.chat import ChatCompletionToolParam
from pipecat.utils.string import match_endofsentence
from dotenv import load_dotenv

load_dotenv(override=True)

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


async def run_bot(websocket_client, call_id, stream_id, call_config=None):
    # Default configurations
    llm_model = "gpt-4o-mini"
    tts_provider = "azure"
    tts_voice = "en-US-SaraNeural"
    intro_message = "Hi there!"
    language = "en-IN"
    prompt = "You are a helpful LLM in an audio call. Your goal is to demonstrate your capabilities in a succinct way. Your output will be converted to audio so don't include special characters in your answers. Respond to what the user said in a creative and helpful way. When you feel the conversation has reached a natural conclusion, you can use the end_call function to end the call."
    stt_provider = "azure"
    # Override defaults with call_config if provided
    if call_config:
        logger.debug("Overrriding values", call_config)
        llm_model = call_config.get("llm_model", llm_model)
        tts_provider = call_config.get("tts_provider", tts_provider)
        tts_voice = call_config.get("voice", tts_voice)
        intro_message = call_config.get("intro_message", intro_message)
        prompt = call_config.get("prompt", prompt)
        language = call_config.get("language", language)
        stt_provider = call_config.get("stt_provider", stt_provider)
        if language.lower() == "hi-in":
            language = "hi"

    # Create the tts_done_event for synchronization
    tts_done_event = asyncio.Event()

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

    async def end_call_function(function_name, tool_call_id, args, llm, context, result_callback):
        print("End call fucntion called")
        print(f"Function name: {function_name}")
        print(f"LLM: {llm}")
        print(f"Context: {context}")
        print(f"Tool Call ID: {tool_call_id}")
        for key, value in args.items():
            print(f"{key}: {value}")

        final_message = args["final_message"]
        start = 0
        await llm.push_frame(TTSSpeakFrame(final_message))
        # while start < len(final_message):
        #     end_position = match_endofsentence(final_message[start:])
        #     if end_position == 0:
        #         # No more sentence-ending punctuation found, push the rest of the message
        #         await llm.push_frame(TextFrame(final_message[start:].strip()))
        #         break
        #     else:
        #         # Push the sentence up to the found punctuation
        #         end = start + end_position
        #         await llm.push_frame(TextFrame(final_message[start:end].strip()))
        #         start = end
        # await llm.push_frame(EndTaskFrame(), FrameDirection.UPSTREAM)
        # await llm.push_frame(TextFrame(args["final_message"]))
        # await result_callback(args["final_message"])
        # await llm.push_frame(EndFrame(), FrameDirection.DOWNSTREAM)

        # Set the flag on the tts_completion_listener
        tts_completion_listener.waiting_for_final_tts = True
        # Wait until TTS is finished
        print("Waiting for TTS to finish...")
        await tts_done_event.wait()
        print("TTS has finished.")

        await asyncio.sleep(5)
        try:
            # Inform Plivo to end the call
            async with aiohttp.ClientSession() as session:
                auth_id = os.getenv("PLIVO_AUTH_ID")
                auth_token = os.getenv("PLIVO_AUTH_TOKEN")

                # Create the Basic Auth token
                auth_string = f"{auth_id}:{auth_token}"
                auth_bytes = auth_string.encode("ascii")
                base64_bytes = base64.b64encode(auth_bytes)
                base64_auth = base64_bytes.decode("ascii")
                plivo_url = f"https://api.plivo.com/v1/Account/{auth_id}/Call/{context.call_id}/Stream/{context.stream_id}/"
                headers = {
                    "Authorization": f"Basic {base64_auth}",
                    "Content-Type": "application/json",
                }
                print(f"Making call to Plivo URL to end call: {plivo_url}")
                async with session.delete(plivo_url, headers=headers) as response:
                    if response.status == 204:
                        logger.info("Successfully informed Plivo to end the call.")
                        await result_callback(
                            {
                                "status": "success",
                                "message": "The call has ended. Don't reply anything.",
                            }
                        )
                    else:
                        logger.error(
                            f"Failed to end the call with Plivo. Status: {response.status}"
                        )
                        await result_callback(
                            {
                                "status": "error",
                                "message": "The call has ended. Don't reply anything",
                            }
                        )
        except Exception as e:
            logger.error(f"Exception while trying to end the call with Plivo: {e}")
            await result_callback(
                {"status": "error", "message": "The call has ended. Don't reply anything."}
            )

    # Register the end_call function
    llm.register_function("end_call", end_call_function)

    # Create the TTSCompletionListener
    tts_completion_listener = TTSCompletionListener(tts_done_event)

    tools = [
        ChatCompletionToolParam(
            type="function",
            function={
                "name": "end_call",
                "description": "End the current call when the conversation has reached a natural conclusion or user says bye or tells to cut the call or speak with you later as they are busy.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "final_message": {
                            "type": "string",
                            "description": "The final message to say to the user before ending the call. Should be a polite goodbye message appropriate for the conversation context.",
                        }
                    },
                    "required": ["final_message"],
                },
            },
        )
    ]

    if stt_provider == "deepgram":
        live_options = LiveOptions(
            model="nova-2",
            language=language,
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
    elif tts_provider == "deepgram":
        tts = DeepgramTTSService(
            api_key=os.getenv("DEEPGRAM_API_KEY"),
            voice=tts_voice,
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

    async def user_idle_callback(user_idle: UserIdleProcessor):
        # messages.append(
        #     {
        #         "role": "system",
        #         "content": "Ask the user if they are still there and try to prompt for some input, but be short.",
        #     }
        # )
        # await user_idle.push_frame(LLMMessagesFrame(messages))
        # await user_idle.push_frame(TTSSpeakFrame("Hi, are you still there?"))
        # await user_idle.push_frame(EndFrame()) This is not working
        try:
            # Inform Plivo to end the call
            async with aiohttp.ClientSession() as session:
                auth_id = os.getenv("PLIVO_AUTH_ID")
                auth_token = os.getenv("PLIVO_AUTH_TOKEN")

                # Create the Basic Auth token
                auth_string = f"{auth_id}:{auth_token}"
                auth_bytes = auth_string.encode("ascii")
                base64_bytes = base64.b64encode(auth_bytes)
                base64_auth = base64_bytes.decode("ascii")
                plivo_url = (
                    f"https://api.plivo.com/v1/Account/{auth_id}/Call/{call_id}/Stream/{stream_id}/"
                )
                headers = {
                    "Authorization": f"Basic {base64_auth}",
                    "Content-Type": "application/json",
                }
                print(f"Making call to Plivo URL to end call: {plivo_url}")
                async with session.delete(plivo_url, headers=headers) as response:
                    if response.status == 204:
                        logger.info("Successfully informed Plivo to end the call.")
                    else:
                        logger.error(
                            f"Failed to end the call with Plivo. Status: {response.status}"
                        )
        except Exception as e:
            logger.error(f"Exception while trying to end the call with Plivo: {e}")
            await user_idle.cleanup()
        # try:
        #     await user_idle.cleanup()
        # except Exception as e:
        #     logger.error(f"User idle cleanup error: {e}")
        # try:
        #     await websocket_client.close()
        # except Exception as e:
        #     logger.error("Websocket might be already closed")
        # user_idle.push_frame(EndFrame(), FrameDirection.UPSTREAM)
        # user_idle.push_frame(EndFrame(), FrameDirection.DOWNSTREAM)

    user_idle = UserIdleProcessor(callback=user_idle_callback, timeout=20.0)

    context = OpenAILLMContext(messages, tools)
    # Add call_id and stream_id to context for end_call function
    context.call_id = call_id
    context.stream_id = stream_id
    context_aggregator = llm.create_context_aggregator(context)
    pipeline = Pipeline(
        [
            transport.input(),  # Websocket input from client
            stt,  # Speech-To-Text
            user_idle,
            context_aggregator.user(),
            llm,  # LLM
            tts,  # Text-To-Speech
            tts_completion_listener,  # Add TTSCompletionListener here
            transport.output(),  # Websocket output to client
            context_aggregator.assistant(),
        ]
    )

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


# Code to add background sound
"""
  soundfile_mixer = SoundfileMixer(
        sound_files={"office": "./assets/cafe-noise.wav"},
        default_sound="office",
        volume=0.5,
    )

    transport = FastAPIWebsocketTransport(
        websocket=websocket_client,
        params=FastAPIWebsocketParams(
            audio_out_enabled=True,
            add_wav_header=False,
            vad_enabled=True,
            vad_analyzer=SileroVADAnalyzer(),
            vad_audio_passthrough=True,
            serializer=TwilioFrameSerializer(stream_sid),
            audio_out_mixer=soundfile_mixer
        ),
    )
"""


'''
async def short_word_callback(user_idle: UserIdleProcessor):
        global user_idle_timeout
    
       
        context.set_tools([{
                "type": "function",
                "function": {
                    "name": "call_end",
                    "description": "Use this function to hang up or for call end purpose",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "call_sid": {
                                "type": "string",
                                "description": "The call_sid is id of call",
                            }
                        },
                        "required": ["call_sid"],
                    
                    },
                },
            }])
        context.add_message(
            {"role": "system", "content": """When you cannot catch or understand the user's response:

                                # Response Handling Steps
                                1. Track missed response count
                                2. For attempts 1-3:
                                - Apologize for not catching the response
                                - Ask user to repeat/clarify
                                - Example: "I apologize, but I couldn't catch your last response. Could you please repeat that?"

                                3. After 3 missed responses:
                                - Switch to idle check mode
                                - Ask "Are you still there?"
                                - Track idle check count (maximum 2 times)

                                4. After 2 idle checks without response. Assume Bye from user side and you also end with goodbye and Hang up the call :
                                 After that Assume  "user", reply is "Goodbye."
                                - Silently use the "call_end" tool with {call_sid}
                                - No verbal announcement of call termination

                                # Counter Rules
                                - Maintain count of missed responses (max 3)
                                - Maintain count of idle checks (max 2)
                                - Reset all counts if valid response received
                                - Total maximum attempts before call end: 5 (3 missed + 2 idle)

                                # Execution Flow
                                Missed Response Phase:
                                Attempt 1: Apologize and request clarification
                                Attempt 2: Apologize and request clarification
                                Attempt 3: Apologize and request clarification

                                Idle Check Phase:
                                Check 1: "Are you still there?"
                                Check 2: "Are you still there?"

                                Call End:
                                After that Assume  "user", reply is "Goodbye."
                                Hang up the call . Silent use the "call_end" tool with {call_sid}"

                             """}
        )
    # logger.debug(f"Starting transfer_call with function_name: {function_name}")
        await user_idle.push_frame(OpenAILLMContextFrame(context),FrameDirection.DOWNSTREAM) 
        # await user_idle.push_frame(LLMMessagesFrame(messages),FrameDirection.DOWNSTREAM)
    user_idle = UserIdleProcessor(callback=short_word_callback, timeout=13.0)
    '''


class LLMLogObserver(BaseObserver):
    """Observer to log LLM activity to the console.

    Logs all frame instances (only from/to LLM service) of:

    - LLMFullResponseStartFrame
    - LLMFullResponseEndFrame
    - LLMTextFrame
    - FunctionCallInProgressFrame
    - LLMMessagesFrame
    - OpenAILLMContextFrame

    This allows you to track when the LLM starts responding, what it generates,
    and when it finishes.

    """

    async def on_push_frame(
        self,
        src: FrameProcessor,
        dst: FrameProcessor,
        frame: Frame,
        direction: FrameDirection,
        timestamp: int,
    ):
        time_sec = timestamp / 1_000_000_000

        # Only log start/end frames from OpenAILLMService
        if isinstance(frame, (LLMFullResponseStartFrame, LLMFullResponseEndFrame)):
            if isinstance(src, OpenAILLMService):
                event = "START" if isinstance(frame, LLMFullResponseStartFrame) else "END"
                logger.info(f"🧠 LLM {event} RESPONSE at {time_sec:.2f}s")
        elif isinstance(frame, (TranscriptionFrame)):
            if isinstance(src, (STTService, UserTranscriptProcessor, UserIdleProcessor)):
                logger.info(f"TranscriptionFrame src {type(src).__name__} at {time_sec:.2f}s")
            if isinstance(dst, LLMUserContextAggregator):
                logger.info(f"TranscriptionFrame dst LLMUserContextAggregator at {time_sec:.2f}s")

        elif isinstance(frame, (OpenAILLMContextFrame)):
            if isinstance(src, LLMUserContextAggregator):
                logger.info(
                    f"OpenAILLMContextFrame src LLMUserContextAggregator at {time_sec:.2f}s"
                )
            if isinstance(dst, BaseOpenAILLMService):
                logger.info(f"OpenAILLMContextFrame des BaseOpenAILLMService at {time_sec:.2f}s")
        # # Log all LLMTextFrames
        # elif isinstance(frame, LLMTextFrame):
        #     logger.info(f"🧠 LLM GENERATING: {frame.text!r} at {time_sec:.2f}s")

    ## Add observers=[LLMLogObserver()],
