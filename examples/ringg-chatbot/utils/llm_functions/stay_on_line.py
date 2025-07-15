# import
from utils.stay_on_line_processor import StayOnLineProcessor

from pipecat.frames.frames import FunctionCallResultProperties
from pipecat.services.llm_service import FunctionCallResultCallback

stay_on_line_tool = {
    "name": "stay_on_line",
    "description": "When the user asks you to wait or hold on or stay on the line, call this function to wait for that duration. And then after that duration, we will resume the call.",
    "parameters": {
        "type": "object",
        "properties": {
            "duration": {
                "type": "integer",
                "description": "The duration in seconds to wait for the user. Default 60.",
            },
        },
        "required": [],
    },
}


async def stay_on_line_handler(
    function_name: str,
    tool_call_id: str,
    args: dict,
    context,
    result_callback: FunctionCallResultCallback,
    function_call_monitor,
    stay_on_line_processor: StayOnLineProcessor,
    bot_logger,
):
    try:
        duration = args.get("duration", 60)
        bot_logger.info(f"User requested hold for {duration}s")
        function_call_monitor.append("stay_on_line_called")
        # Initiate hold
        await stay_on_line_processor.start_hold(duration)
        # Return immediately (no spoken reply)
        await result_callback(
            {
                "status": "success",
                "message": f"Staying online. Waiting for {duration} seconds for the user to resume the call.",
            },
            properties=FunctionCallResultProperties(run_llm=False),
        )
    except Exception as e:
        bot_logger.error(f"Error staying online: {e}")
        await result_callback(None)
