import asyncio  # noqa: D100
from typing import Optional

from starlette.websockets import WebSocket, WebSocketState
from utils.constants import MONITOR_END_CALL_CALLED

from pipecat.frames.frames import (
    CancelFrame,
    TTSSpeakFrame,
)
from pipecat.pipeline.task import PipelineTask
from pipecat.processors.frame_processor import FrameDirection
from pipecat.transports.network.fastapi_websocket import FastAPIWebsocketTransport

from ..api_calls import update_webcall_status
from ..generic_functions.cleanup import cleanup_connection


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
    function_call_monitor,
    logger,
    transport: Optional[FastAPIWebsocketTransport] = None,
    record_locally=False,
):
    try:
        if provider == "plivo":
            # Plivo auto-hangup is now handled by the serializer
            if websocket.client_state != WebSocketState.DISCONNECTED:
                await transport.input().cancel(CancelFrame())
                await transport.output().process_frame(CancelFrame(), FrameDirection.DOWNSTREAM)
            return True
        elif provider == "exotel":
            if websocket.client_state != WebSocketState.DISCONNECTED:
                # await task.cancel()
                await transport.input().cancel(CancelFrame())
                await transport.output().cancel(CancelFrame())
                # await websocket.close()
                # await cleanup_connection(
                #     callback_call_id,
                #     context_aggregator,
                #     transcript_handler,
                #     task,
                #     task_references,
                #     function_call_monitor,
                #     logger,
                #     record_locally,
                # )
            return True
        elif provider == "twilio":
            if websocket.client_state != WebSocketState.DISCONNECTED:
                await transport.input().cancel(CancelFrame())
                await transport.output().process_frame(CancelFrame(), FrameDirection.DOWNSTREAM)
            return True
        elif provider in ["custom", "asterisk"]:
            if websocket.client_state != WebSocketState.DISCONNECTED:
                # await task.cancel()
                await transport.input().cancel(CancelFrame())
                await transport.output().process_frame(CancelFrame(), FrameDirection.DOWNSTREAM)
                # await cleanup_connection(
                #     callback_call_id,
                #     context_aggregator,
                #     transcript_handler,
                #     task,
                #     task_references,
                #     function_call_monitor,
                #     logger,
                #     record_locally,
                # )
            return True
        elif provider == "convox":
            # ConVox auto-hangup is now handled by the serializer
            if websocket.client_state != WebSocketState.DISCONNECTED:
                await transport.input().cancel(CancelFrame())
                await transport.output().process_frame(CancelFrame(), FrameDirection.DOWNSTREAM)
            return True
        elif provider == "livekit":
            # make a call to calling backend with status as completed
            await update_webcall_status(
                call_id=call_id,
                callback_call_id=callback_call_id,
                status="completed",
                sub_status="completed",
                logger=logger,
            )
            # await transport.cleanup()
            await cleanup_connection(
                callback_call_id,
                call_id,
                context_aggregator,
                transcript_handler,
                task,
                task_references,
                function_call_monitor,
                logger,
                record_locally,
            )
            logger.info("successfully closed the webrtc connection!", call_id=callback_call_id)
            return True
        elif provider == "smallwebrtc":
            # For SmallWebRTC, send CancelFrame to terminate the pipeline
            logger.info("Ending SmallWebRTC connection", call_id=callback_call_id)
            if transport:
                await transport.input().cancel(CancelFrame())
                await transport.output().process_frame(CancelFrame(), FrameDirection.DOWNSTREAM)
            else:
                # Fallback: queue a CancelFrame directly to the task
                await task.queue_frame(CancelFrame())
            logger.info("SmallWebRTC end call completed", call_id=callback_call_id)
            return True

    except Exception as e:
        print(e)
        logger.exception("End call failed", call_id=callback_call_id)
        return False


async def end_call_function(
    function_name,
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
    task: PipelineTask,
    task_references,
    bot_speaking_frame_monitor,
    final_message_done_event,
    function_call_monitor,
    logger,
    transport: Optional[FastAPIWebsocketTransport] = None,
):
    logger.debug("End call function called")
    function_call_monitor.append(MONITOR_END_CALL_CALLED)
    final_message = args["final_message"]
    await llm.push_frame(TTSSpeakFrame(final_message))

    # Set flag to monitor inactivity and start monitoring task
    bot_speaking_frame_monitor.waiting_for_final_message = True
    bot_speaking_frame_monitor.last_frame_time = None

    async def wait_for_bot_speaking_inactivity():
        try:
            while True:
                await asyncio.sleep(0.2)
                if bot_speaking_frame_monitor.last_frame_time is None:
                    continue
                elapsed = (
                    asyncio.get_event_loop().time() - bot_speaking_frame_monitor.last_frame_time
                )
                if elapsed >= 0.5:
                    break
            final_message_done_event.set()
        except asyncio.CancelledError:
            final_message_done_event.set()
            raise

    inactivity_task = asyncio.create_task(wait_for_bot_speaking_inactivity())
    task_references.append(inactivity_task)
    logger.debug("Waiting for final message audio to finish...")
    await final_message_done_event.wait()
    logger.debug("Final message audio has been sent.")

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
        function_call_monitor,
        logger,
        transport,
    )
    return success
