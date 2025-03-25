from ..transcript import TranscriptHandler, store_transcript  # noqa: D100


async def cleanup_connection(
    callback_call_id,
    context_aggregator,
    transcript_handler: TranscriptHandler,
    task,
    task_references,
    logger,
):
    logger.info(f"Performing connection cleanup for {callback_call_id}")
    if transcript_handler.messages:
        history = [
            {"role": msg.role, "content": msg.content} for msg in transcript_handler.messages
        ]
    else:
        history = context_aggregator.assistant().context.get_messages_for_persistent_storage()
    await store_transcript(callback_call_id, history)
    logger.debug(f"Stored transcript with length: {len(history)}")
    # await task.queue_frame(CancelFrame())
    await task.cancel()
    for t in task_references:
        logger.debug("Cancelling new bot tasks")
        t.cancel()
    task_references.clear()
