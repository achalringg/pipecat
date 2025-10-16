import random
import time

from weaviate.classes.query import Filter
from pipecat.frames.frames import FunctionCallResultProperties

from pipecat.frames.frames import TTSSpeakFrame
from utils.constants import MONITOR_QUERY_KB_CALLED


async def query_knowledge_base(
    function_name,
    tool_call_id,
    arguments,
    tts,
    pre_query_phrases,
    kb_name_to_id_map,
    weaviate_client,
    collection_name,
    result_callback,
    function_call_monitor,
    logger,
):
    function_call_monitor.append(MONITOR_QUERY_KB_CALLED)
    if random.random() < 0.6:
        if len(pre_query_phrases) > 0:
            phrase = random.choice(pre_query_phrases)
            await tts.queue_frame(TTSSpeakFrame(phrase))

    logger.info(f"Querying knowledge base for question {tool_call_id}: {arguments['question']}")
    question = arguments["question"]

    try:
        # Check if the knowledge base exists
        # rag_file_name = arguments["rag_file_name"]
        # if rag_file_name not in kb_name_to_id_map:
        #     logger.error(
        #         f"Knowledge base '{rag_file_name}' not found in available knowledge bases: {list(kb_name_to_id_map.keys())}"
        #     )
        #     answer = f"Not able to fetch the information at the moment."
        #     await result_callback(answer)
        #     return
        # Just get the value
        if kb_name_to_id_map is None or not kb_name_to_id_map:
            kb_id = None
        else:
            kb_id = next(iter(kb_name_to_id_map.values()))

        if kb_id is None:
            logger.error(f"Kb Id not found in {tool_call_id}")
            answer = f"Not able to fetch the information at the moment."
            await result_callback(answer, properties=FunctionCallResultProperties(run_llm=True))
            return
        start = time.perf_counter()

        collection = weaviate_client.collections.get(collection_name)
        response = await collection.query.near_text(
            query=question,
            limit=4,
            filters=Filter.by_property("knowledge_base_id").equal(kb_id),
        )
        end = time.perf_counter()
        logger.info(f"Time taken for kb query {tool_call_id}: {end - start:.2f} seconds")

        if len(response.objects) == 0:
            answer = "No relevant information found."
        else:
            answer_list = list()
            for object_ in response.objects:
                answer_list.append(object_.properties["chunk"])
            answer = "\n".join(answer_list)

        await result_callback(answer, properties=FunctionCallResultProperties(run_llm=True))

    except Exception as e:
        logger.error(f"Error during knowledge base query {tool_call_id}: {str(e)}")
        answer = "Technical issue in fetching the relevant information."
        await result_callback(answer, properties=FunctionCallResultProperties(run_llm=True))
