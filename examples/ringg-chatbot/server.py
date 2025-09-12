# IMPORTANT: Import patch_imports first to handle missing dependencies
import asyncio
import json
import os
import re  # Import re for regex matching
import signal
import subprocess
import time  # Import time for sleep
import traceback
import urllib.parse
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional
from urllib.parse import parse_qs

import aioboto3
import aiohttp
import plivo
import redis.asyncio as redis
import uvicorn
from bot import run_bot, run_bot_webrtc
from botocore.exceptions import ClientError
from env_config import api_config
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Request, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from kubernetes_asyncio import client as async_client
from kubernetes_asyncio import config as async_config
from loguru import logger
from rag.weaviate_client import weaviate_client_manager
from starlette.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse
from starlette.status import HTTP_503_SERVICE_UNAVAILABLE  # Import status code
from starlette.websockets import WebSocketDisconnect, WebSocketState
from twilio.rest import Client
from utils.asterisk_ari_client import (
    AsyncAsteriskARIError,
    cleanup_asterisk_session,
    create_asterisk_call,
)

# from utils.analyzer_pool import initialize_smart_turn_pool
from utils.call_status import update_call_status
from utils.constants import ASTERISK, UBONA
from utils.generic_functions.common import call_config_validator
from utils.http_client import create_http_client_session
from utils.plivo_async_client import AsyncPlivoAPIError, cleanup_plivo_session, create_plivo_call
from utils.rate_limiter import (
    CircuitBreakerError,
    RetryWithExponentialBackoff,
    with_plivo_rate_limiting_and_circuit_breaker,
    with_twilio_rate_limiting_and_circuit_breaker,
)
from utils.transcript import get_transcript_text, get_transcript_url
from utils.tts import (
    get_tts_file_from_redis,  # Import the new function
    put_file_on_redis,
)
from utils.twilio_async_client import AsyncTwilioAPIError, cleanup_twilio_client, create_twilio_call

# IMPORTANT: This logger_config import must come first, before any other imports that might use loguru
from pipecat.utils import logger_config

# Add after the existing imports
session = aioboto3.Session(
    aws_access_key_id=api_config.AWS_ACCESS_KEY_ID,
    aws_secret_access_key=api_config.AWS_SECRET_ACCESS_KEY,
    region_name=api_config.AWS_REGION,
)
BUCKET_NAME = api_config.S3_BUCKET_NAME

REDIS_URL = api_config.REDIS_URL
redis_pool = None
redis_client = None
is_shutting_down = False
DOCKER_KILL_TIMEOUT = 240

# Global async Kubernetes client
k8s_client = None

# If preStop fails for any reason and the pod receives SIGTERM directly,
# also set the shared drain flag so readiness fails immediately.


def _sigterm_handler(*_):
    try:
        Path("/tmp/DRaining").touch()
    except Exception:
        pass


try:
    signal.signal(signal.SIGTERM, _sigterm_handler)
except Exception:
    # Not all environments allow setting signals (e.g., non-main thread)
    pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Initialize connection
    global redis_pool, redis_client, is_shutting_down, k8s_client

    # Initialize connections
    # Set decode_responses=False to handle binary data like cached MP3s correctly
    redis_pool = redis.ConnectionPool.from_url(REDIS_URL, decode_responses=False)
    redis_client = redis.Redis.from_pool(redis_pool)
    logger.info("Redis connection pool initialized (decode_responses=False)")

    # Initialize async Kubernetes client
    if api_config.ENVIRONMENT in ["production", "staging"]:
        async_config.load_incluster_config()
        k8s_client = async_client.CoreV1Api()
        logger.info("Using in-cluster Kubernetes configuration and initialized k8s client")

    # Initialize Smart Turn analyzer pool for zero-latency turn detection
    # try:
    #     if api_config.ENABLE_SMART_TURN:
    #         logger.info(f"Initializing Smart Turn analyzer pool (size={api_config.ANALYZER_POOL_SIZE})")

    #         smart_turn_pool = await initialize_smart_turn_pool(
    #             pool_size=api_config.ANALYZER_POOL_SIZE,
    #             enable_smart_turn=api_config.ENABLE_SMART_TURN
    #         )

    #         if smart_turn_pool:
    #             logger.info("Smart Turn analyzer pool initialized and warmed successfully")
    #         else:
    #             logger.info("Smart Turn disabled or pool initialization skipped")
    #     else:
    #         logger.info("Smart Turn is disabled in configuration")
    # except Exception as e:
    #     logger.error(f"Failed to initialize Smart Turn analyzer pool: {e}")
    #     logger.info("Continuing without pre-warmed Smart Turn analyzers")

    is_shutting_down = False
    yield
    is_shutting_down = True
    logger.info("Application is shutting down, waiting for active calls to complete...")
    # Wait for active websocket connections to finish (with timeout)
    if websocket_connections:
        logger.info(f"Waiting for {len(websocket_connections)} active connections to complete...")
        timeout = DOCKER_KILL_TIMEOUT - 30  # seconds (less than Docker's stop timeout)
        start_time = time.time()

        while websocket_connections and (time.time() - start_time < timeout):
            active_calls = ", ".join(websocket_connections.keys())
            logger.info(
                f"Still waiting for {len(websocket_connections)} connections: {active_calls}"
            )
            await asyncio.sleep(10)
    # Clean up resources
    if redis_client:
        await redis_client.aclose()

    # Clean up HTTP client sessions
    await cleanup_asterisk_session()
    await cleanup_plivo_session()
    await cleanup_twilio_client()

    # Clean up Kubernetes client
    if k8s_client:
        await k8s_client.api_client.close()
        logger.info("Kubernetes client closed")

    logger.info("Graceful shutdown completed")
    # Wait for active websocket connections to finish (with timeout)


app = FastAPI(lifespan=lifespan)
router = APIRouter()

# Mount SmallWebRTC prebuilt UI only in development
if api_config.ENVIRONMENT in ["development", "local"]:
    try:
        from pipecat_ai_small_webrtc_prebuilt.frontend import SmallWebRTCPrebuiltUI

        app.mount("/client", SmallWebRTCPrebuiltUI)
        logger.info("SmallWebRTC prebuilt UI mounted at /client/ (development only)")
    except ImportError:
        logger.info("SmallWebRTC prebuilt UI not available")


# Dependency to verify X-API-KEY header for specific endpoints
async def verify_x_api_key_header(x_api_key: str = Header(None)):
    if not x_api_key or x_api_key != api_config.X_API_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")


ngrok_url = api_config.NGROK_URL
print("ngrok_url:", ngrok_url)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Allow all origins for testing
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

websocket_connections = {}
redis_prefix = "pc_"


@router.get("/data")
def handle_schema():
    from rag.helpers import agent

    return agent("prahlad से इंस्टामार्ट के नजदीकी जोन कौन से हैं?")

    import weaviate.classes as wvc

    # FOR sheet
    # query = "which is the best zone for me?"
    # field_descriptions = """
    # **Field Information:**
    # - City: Where deliveries occur (e.g., Ahmedabad)
    # - Zone: Specific delivery area within city (e.g., Prahlad Nagar)
    # - Fleet: Service type (Instamart/Food)
    # - day21_orders: Orders needed to qualify for bonus
    # - day21_bonus: Bonus amount for completing 21-day orders
    # - total_bonus: Bonus amount that the user will receive
    # - bag_price: Upfront equipment cost
    # - nearest_zone: Nearby alternative zones
    # - nearest_zone_bonus: Bonus amounts in nearby zones
    # """

    # formatting_instructions = f"""
    # DIRECTIVES:
    # 1. Report exact bonus numbers from day21_bonus/total_bonus if available
    # 2. Compare with nearest_zone_bonus when higher
    # 3. Only say 'no info' if ALL bonus fields = 0 \n
    # '{query}'

    # {field_descriptions}
    # """

    # # FOR faq
    # # query = "How can i maximize my earnings?"
    # # formatting_instructions = f"Keep the answer short and concise to the query - {query}"
    # return weaviate_client.collections.get(collection_name2).generate.near_text(query=query, limit=10, grouped_task=formatting_instructions, )


def get_redis_key(call_id: str) -> str:
    """Generates a prefixed Redis key for a given call ID."""
    return f"{redis_prefix}{call_id}"


async def get_call_config(call_id: str):
    """Gets call config from Redis. Decodes bytes to string before JSON parsing."""
    call_config_bytes = await redis_client.get(get_redis_key(call_id))
    call_config = json.loads(call_config_bytes.decode("utf-8")) if call_config_bytes else None
    return call_config


async def set_call_config(call_id: str, call_config):
    """Sets call config in Redis. Encodes JSON string to bytes."""
    await redis_client.setex(
        get_redis_key(call_id), 60 * 60, json.dumps(call_config).encode("utf-8")
    )


async def delete_call_config(call_id: str):
    return
    """We might not need this as we have an expiry of 1 hour."""
    # try:
    #     redis_key = get_redis_key(call_id)
    #     if await redis_client.exists(redis_key):
    #         await redis_client.delete(redis_key)
    # except Exception as e:
    #     logger.error(f"Error deleting call config for call_id {call_id}: {e}", call_id=call_id)


@router.post("/inbound_plivo_hangup")
async def inbound_plivo_hangup_callback(request: Request):
    start_time = time.time()  # Track API start time
    call_sid = None
    try:
        request_body = await request.body()
        body_str = request_body.decode("utf-8")
        parsed_params = parse_qs(body_str)
        call_sid = parsed_params.get("CallUUID", [None])[0]
        url = f"{api_config.CALLING_BACKEND_URL}/calling/inbound/status"

        call_status = parsed_params.get("CallStatus", [None])[0]
        call_sub_status = parsed_params.get("HangupCauseName", [None])[0]
        if call_sub_status and "XML" in call_sub_status:
            call_sub_status = "Normal Hangup"

        # Delete call config using helper function
        await delete_call_config(call_sid)
        transcript = get_transcript_url(call_sid)
        logger.info(
            f"Plivo inbound hangup - call_sid={call_sid}, call_status={call_status}, call_sub_status={call_sub_status}, url={url}",
            call_id=call_sid,
        )
        async with create_http_client_session() as session:
            async with session.patch(
                url,
                json={
                    "call_sid": call_sid,
                    "status": call_status,
                    "sub_status": call_sub_status,
                    "call_provider": "plivo",
                    "transcript": transcript,
                },
            ) as response:
                logger.info("Got response for plivo_hangup_callback to backend", call_id=call_sid)
                if response.status == 200:
                    response_json = await response.json()
                    res_message = response_json.get("message", "no message found")
                else:
                    response_text = await response.text()
                    res_message = f"{response_text}"
                res_message = res_message.replace("{", "").replace("}", "")

                # Log API completion time
                completion_time = time.time() - start_time
                logger.info(
                    f"Plivo inbound hangup completed - call_sid={call_sid}, completion_time={completion_time:.3f}s, response_status={response.status}, response={res_message}",
                    call_id=call_sid,
                )
    except HTTPException as e:
        # Log API completion time even for failures
        completion_time = time.time() - start_time
        logger.error(
            f"Plivo inbound hangup HTTPException - call_sid={call_sid}, completion_time={completion_time:.3f}s, error={e}",
            call_id=call_sid,
        )
        raise e  # Re-raise the HTTPException to send the same status code and message
    except Exception as e:
        # Log API completion time even for failures
        completion_time = time.time() - start_time
        logger.error(
            f"Plivo inbound hangup failed - call_sid={call_sid}, completion_time={completion_time:.3f}s, error={e}",
            call_id=call_sid,
        )
        raise HTTPException(status_code=500, detail="Internal Server Error")


@router.get("/plivo/capture_extention")
@router.post("/plivo/capture_extention")
async def capture_extention(request: Request):
    start_time = time.time()  # Track API start time
    global ngrok_url
    # request_body = await request.body()

    query_params = dict(request.query_params)
    call_sid = query_params.get("CallUUID")  # Extract call SID from query params

    logger.info(
        f"Plivo capture extension - call_sid={call_sid}, query_params={query_params}",
        call_id=call_sid,
    )
    # Build URL with all query parameters
    url_string = f"{ngrok_url}/pc/v1/inbound_call"

    # Add all query parameters from the request
    params = []
    for key, value in query_params.items():
        params.append(f"{key}={value}")

    if params:
        url_string += "?" + "&".join(params)

    response_str = f"""
    <Response>
        <GetDigits action="{url_string}" method="POST" numDigits="4">
        </GetDigits>
    </Response>
    """

    # Log API completion time
    completion_time = time.time() - start_time
    logger.info(
        f"Plivo capture extension completed - call_sid={call_sid}, completion_time={completion_time:.3f}s",
        call_id=call_sid,
    )

    return HTMLResponse(response_str, media_type="application/xml")


@router.post("/inbound_call")
async def make_plivo_inbound_call(request: Request):
    start_time = time.time()  # Track API start time
    call_sid = None
    try:
        request_body = await request.body()
        body_str = request_body.decode("utf-8")
        parsed_params = parse_qs(body_str)

        from_number = parsed_params.get("From", [None])[0]
        to_number = parsed_params.get("To", [None])[0]
        call_sid = parsed_params.get("CallUUID", [None])[0]
        client = parsed_params.get("client", [None])[0]
        digits = parsed_params.get("Digits", [None])[0]
        # Build the URL with appropriate query parameters
        url = f"{api_config.CALLING_BACKEND_URL}/calling/inbound"

        # Add query parameters as needed
        params = []
        if digits is not None:
            params.append(f"digits={digits}")
        if client is not None:
            params.append(f"client={client}")

        # Append parameters to URL if any exist
        if params:
            url = f"{url}?{'&'.join(params)}"

        logger.info(
            f"Data received: from_number={from_number}, to_number={to_number}, call_sid={call_sid}, url= {url}, digits= {digits}",
            call_id=call_sid,
        )

        async with create_http_client_session() as session:
            async with session.post(
                url,
                json={"from_number": from_number, "to_number": to_number, "call_sid": call_sid},
            ) as response:
                try:
                    response.raise_for_status()
                    call_details = await response.json()
                    logger.info(
                        "Ringing callback Response status: {}, Response body: {}",
                        response.status,
                        call_details,
                        call_id=call_sid,
                    )
                except aiohttp.ClientResponseError as cre:
                    if 400 <= cre.status < 500:
                        # Return Plivo Hangup XML
                        with open("templates/plivo-hangup.xml") as f:
                            hangup_xml = f.read()
                        logger.warning(
                            f"Returning Plivo Hangup XML due to 4xx from backend: {cre.status}",
                            call_id=call_sid,
                        )
                        return HTMLResponse(hangup_xml, media_type="application/xml")
                    else:
                        raise

        call_config_validator(call_details.get("call_config"))
        max_call_length = call_details.get("call_config").get("max_call_length", 240)
        encoded_call_sid = urllib.parse.quote(call_sid)

        # Using call_sid instead of call_id because the hangup url doesn't send call_id
        await set_call_config(call_sid, call_details.get("call_config"))

        # Add /pc prefix to the WebSocket URL path
        # Construct the WebSocket URL with the new prefix
        wss_ngrok_url = ngrok_url.replace("https:", "wss:") + "/pc/v1/ws"
        if not max_call_length:
            # Note this case would arise only if the user passes 0 in the  max_call_length in the call_config.
            max_call_length = 240

        wss_ngrok_url += f"?callback_call_id={encoded_call_sid}"

        logger.info(f"Encoded wss_ngrok_url: {wss_ngrok_url}", call_id=call_sid)

        # Get record setting from call_config
        record_locally = call_details.get("call_config", {}).get("record", False)

        # If recording locally, disable Plivo's recording
        record_session = "false" if record_locally else "true"

        with open("templates/plivo-stream.xml") as f:
            formated_xml = f.read().format(
                ngrok_url=wss_ngrok_url,
                max_call_length=max_call_length,
                record_session=record_session,
            )

        # Log API completion time
        completion_time = time.time() - start_time
        logger.info(
            f"Plivo inbound call completed - call_sid={call_sid}, completion_time={completion_time:.3f}s",
            call_id=call_sid,
        )

        # get_call_config_url.format(callback_call_id)
        return HTMLResponse(formated_xml, media_type="application/xml")

    except HTTPException as e:
        logger.exception(f"HTTPException occurred in make_inbound_call", call_id=call_sid)
        logger.exception(traceback.format_exc(), call_id=call_sid)
        raise e  # Re-raise the HTTPException to send the same status code and message
    except Exception as e:
        # Log API completion time even for failures
        completion_time = time.time() - start_time
        logger.error(
            f"Plivo inbound call failed - call_sid={call_sid}, completion_time={completion_time:.3f}s, error={e}",
            call_id=call_sid,
        )
        logger.exception(f"Exception occurred in make_inbound_call", call_id=call_sid)
        logger.exception(traceback.format_exc(), call_id=call_sid)
        raise HTTPException(status_code=500, detail="Internal Server Error")


@router.post("/call", dependencies=[Depends(verify_x_api_key_header)])
async def make_call(request: Request):
    try:
        call_details = await request.json()
        print(f"make_call request body:{call_details}")
        call_id = call_details.get("call_id")
        # logger.info(f"make_call request body:{call_details}", call_id=call_id)
        call_config_validator(call_details.get("call_config"))

        update_call_status_url = call_details.get("update_call_status_url")
        max_call_length = call_details.get("call_config").get("max_call_length", 240)
        encoded_call_id = urllib.parse.quote(call_id)
        record = call_details.get("call_config", {}).get("record", False)
        # Add /pc prefix to callback URLs
        if update_call_status_url:
            encoded_update_call_status_url = urllib.parse.quote(update_call_status_url)
            await set_call_config(call_id, call_details.get("call_config"))
            # Construct callback URLs with the new prefix
            answer_url = f"{ngrok_url}/pc/v1/start_call?callback_call_id={encoded_call_id}&max_call_length={max_call_length}&record={record}&telephony_source=plivo"
            hangup_url = f"{ngrok_url}/pc/v1/plivo_hangup_callback?update_call_status_url={encoded_update_call_status_url}&callback_call_id={encoded_call_id}"
            ring_url = f"{ngrok_url}/pc/v1/ring_call?update_call_status_url={encoded_update_call_status_url}&callback_call_id={encoded_call_id}"
        else:
            await set_call_config(call_id, call_details.get("call_config"))
            answer_url = (
                # Construct callback URLs with the new prefix
                f"{ngrok_url}/pc/v1/start_call?callback_call_id={encoded_call_id}&record={record}&telephony_source=plivo"
            )
            hangup_url = (
                f"{ngrok_url}/pc/v1/plivo_hangup_callback?callback_call_id={encoded_call_id}"
            )
            ring_url = f"{ngrok_url}/pc/v1/ring_call?callback_call_id={encoded_call_id}"

        # Initialize retry mechanism with configured parameters
        retry_handler = RetryWithExponentialBackoff(
            max_attempts=api_config.TELEPHONY_RETRY_MAX_ATTEMPTS,
            initial_delay=api_config.TELEPHONY_RETRY_INITIAL_DELAY,
            max_delay=api_config.TELEPHONY_RETRY_MAX_DELAY,
            exponential_base=api_config.TELEPHONY_RETRY_EXPONENTIAL_BASE,
        )

        # Async Plivo call with rate limiting, circuit breaker, and retry logic
        async def make_plivo_call():
            return await create_plivo_call(
                auth_id=api_config.PLIVO_AUTH_ID,
                auth_token=api_config.PLIVO_AUTH_TOKEN,
                from_=call_details.get("from"),
                to_=call_details.get("recipient_phone_number"),
                answer_url=answer_url,
                hangup_url=hangup_url,
                ring_url=ring_url,
                answer_method="POST",
            )

        # Execute with rate limiting and circuit breaker protection
        # Only retry non-timeout exceptions to prevent duplicate calls
        plivo_response = await retry_handler.execute(
            lambda: with_plivo_rate_limiting_and_circuit_breaker(make_plivo_call()),
            retryable_exceptions=(AsyncPlivoAPIError,),
        )

        logger.info(
            f"Plivo call initiated successfully to {call_details.get('recipient_phone_number')}",
            call_id=call_id,
        )

    except HTTPException as e:
        logger.error(f"HTTPException occurred in make_call: {e}", call_id=call_id)
        raise e  # Re-raise the HTTPException to send the same status code and message
    except CircuitBreakerError:
        logger.error(f"Circuit breaker open - Plivo API unavailable", call_id=call_id)
        raise HTTPException(status_code=503, detail="Telephony service temporarily unavailable")
    except AsyncPlivoAPIError as e:
        logger.error(f"Plivo API error in make_call: {e}", call_id=call_id)
        # Handle timeout errors specially to indicate potential success
        if hasattr(e, "error_code") and e.error_code in ["TIMEOUT", "RESPONSE_TIMEOUT"]:
            logger.warning(f"Call may have succeeded despite timeout error", call_id=call_id)
            # Return 202 (Accepted) to indicate the request was processed but outcome is uncertain
            raise HTTPException(
                status_code=202, detail="Call initiated - outcome uncertain due to timeout"
            )
        # Map other Plivo API errors to appropriate HTTP status codes
        elif e.status_code >= 500:
            raise HTTPException(status_code=503, detail="Telephony service error")
        elif e.status_code == 429:
            raise HTTPException(status_code=429, detail="Rate limit exceeded, please retry later")
        elif e.status_code >= 400:
            raise HTTPException(status_code=400, detail=f"Invalid request: {e.message}")
        else:
            raise HTTPException(status_code=500, detail="Telephony service error")
    except (aiohttp.ClientError, asyncio.TimeoutError) as e:
        logger.error(f"Network/timeout error in make_call: {e}", call_id=call_id)
        raise HTTPException(status_code=503, detail="Telephony service timeout")
    except Exception as e:
        logger.error(f"Unexpected exception occurred in make_call: {e}", call_id=call_id)
        raise HTTPException(status_code=500, detail="Internal Server Error")


@router.post("/twilio/call", dependencies=[Depends(verify_x_api_key_header)])
async def make_call_via_twilio(request: Request):
    try:
        call_details = await request.json()
        print(f"make_call request body:{call_details}")
        call_id = call_details.get("call_id")
        # logger.info(f"make_call request body:{call_details}", call_id=call_id)
        call_config_validator(call_details.get("call_config"))

        update_call_status_url = call_details.get("update_call_status_url")
        max_call_length = call_details.get("call_config").get("max_call_length", 240)
        encoded_call_id = urllib.parse.quote(call_id)
        twilio_record = not call_details.get("call_config", {}).get("record", False)

        encoded_update_call_status_url = urllib.parse.quote(update_call_status_url)
        await set_call_config(call_id, call_details.get("call_config"))
        # Construct callback URLs with the new prefix

        answer_url = f"{ngrok_url}/pc/v1/start_call?callback_call_id={encoded_call_id}&max_call_length={max_call_length}&record={twilio_record}&telephony_source=twilio"
        status_url = f"{ngrok_url}/pc/v1/twilio/call_status?update_call_status_url={encoded_update_call_status_url}&callback_call_id={encoded_call_id}"

        # Initialize retry mechanism with configured parameters
        retry_handler = RetryWithExponentialBackoff(
            max_attempts=api_config.TELEPHONY_RETRY_MAX_ATTEMPTS,
            initial_delay=api_config.TELEPHONY_RETRY_INITIAL_DELAY,
            max_delay=api_config.TELEPHONY_RETRY_MAX_DELAY,
            exponential_base=api_config.TELEPHONY_RETRY_EXPONENTIAL_BASE,
        )

        # Async Twilio call with rate limiting, circuit breaker, and retry logic
        async def make_twilio_call():
            return await create_twilio_call(
                account_sid=api_config.TWILIO_ACCOUNT_SID,
                auth_token=api_config.TWILIO_AUTH_TOKEN,
                from_=call_details.get("from"),
                to=call_details.get("recipient_phone_number"),
                url=answer_url,
                record=twilio_record,
                status_callback=status_url,
                status_callback_event=[
                    "initiated",
                    "ringing",
                    "answered",
                    "completed",
                    "failed",
                    "no-answer",
                ],
                status_callback_method="POST",
                time_limit=max_call_length,
            )

        # Execute with rate limiting and circuit breaker protection
        twilio_response = await retry_handler.execute(
            lambda: with_twilio_rate_limiting_and_circuit_breaker(make_twilio_call()),
            retryable_exceptions=(AsyncTwilioAPIError, Exception),
        )

        logger.info(
            f"Twilio call initiated successfully to {call_details.get('recipient_phone_number')} (SID: {twilio_response.get('sid')})",
            call_id=call_id,
        )
    except HTTPException as e:
        logger.error(f"HTTPException occurred in make_call_via_twilio: {e}", call_id=call_id)
        raise e  # Re-raise the HTTPException to send the same status code and message
    except CircuitBreakerError:
        logger.error(f"Circuit breaker open - Twilio API unavailable", call_id=call_id)
        raise HTTPException(status_code=503, detail="Telephony service temporarily unavailable")
    except AsyncTwilioAPIError as e:
        logger.error(f"Twilio API error in make_call_via_twilio: {e}", call_id=call_id)
        # Map Twilio API errors to appropriate HTTP status codes
        if e.status_code >= 500:
            raise HTTPException(status_code=503, detail="Telephony service error")
        elif e.status_code == 429:
            raise HTTPException(status_code=429, detail="Rate limit exceeded, please retry later")
        elif e.status_code >= 400:
            raise HTTPException(status_code=400, detail=f"Invalid request: {e.message}")
        else:
            raise HTTPException(status_code=500, detail="Telephony service error")
    except Exception as e:
        logger.error(f"Unexpected exception occurred in make_call_via_twilio: {e}", call_id=call_id)
        raise HTTPException(status_code=500, detail="Internal Server Error")


@router.post("/start_call")
async def start_call(
    request: Request,
):
    request_body = await request.body()

    query_params = dict(request.query_params)
    callback_call_id: str = query_params.get("callback_call_id", None)
    max_call_length: int = query_params.get("max_call_length", None)
    telephony_source: str = query_params.get("telephony_source", "plivo")
    """
    Request body: b'ALegRequestUUID=38cb006a-e25d-4455-9862-27550dbea7e9&ALegUUID=38cb006a-e25d-4455-9862-27550dbea7e9&BillRate=0.005&CallStatus=in-progress&CallUUID=38cb006a-e25d-4455-9862-27550dbea7e9&CountryCode=IN&Direction=outbound&Event=StartApp&From=918035735900&ParentAuthID=MAZJNLNJIYNWMZYZHIMM&RequestUUID=38cb006a-e25d-4455-9862-27550dbea7e9&RouteType=Domestic_Anchored&STIRAttestation=Not+Applicable&STIRVerification=Not+Applicable&SessionStart=2024-10-25+14%3A13%3A37.779297&To=919494865411'
    """
    # Add /pc prefix to the WebSocket URL path
    # Construct the WebSocket URL with the new prefix
    wss_ngrok_url = ngrok_url.replace("https:", "wss:") + "/pc/v1/ws"
    if not max_call_length:
        # Note this case would arise only if the user passes 0 in the  max_call_length in the call_config.
        max_call_length = 240

    encoded_call_id = urllib.parse.quote(callback_call_id)
    wss_ngrok_url += f"?callback_call_id={encoded_call_id}&amp;telephony_source={telephony_source}"

    # Get record setting from query params
    record_locally = query_params.get("record", "False").lower() == "true"

    # If recording locally, disable Plivo's recording
    record_session = "false" if record_locally else "true"

    # Get the absolute path to the templates directory
    templates_dir = os.path.join(os.path.dirname(__file__), "templates")

    if telephony_source == "plivo":
        template_path = os.path.join(templates_dir, "plivo-stream.xml")
        with open(template_path) as f:
            template_content = f.read()
    elif telephony_source == "twilio":
        template_path = os.path.join(templates_dir, "twilio-stream.xml")
        with open(template_path) as f:
            template_content = f.read()

    logger.info(f"encoded wss_ngrok_url: {wss_ngrok_url}", call_id=callback_call_id)

    if record_session == "false":
        # Use regex to remove the entire Record element regardless of its content
        # This will match <Record ...any content... />
        template_content = re.sub(r"\s*<Record.*?/>\s*", "\n    ", template_content)

    formatted_xml = template_content.format(
        ngrok_url=wss_ngrok_url,
        max_call_length=max_call_length,
        record_session=record_session,
        callback_call_id=callback_call_id,
        telephony_source=telephony_source,
    )
    print(f"{formatted_xml}")
    # get_call_config_url.format(callback_call_id)
    return HTMLResponse(formatted_xml, media_type="application/xml")


@router.post("/twilio/call_status")
async def twilio_call_statu(request: Request):
    request_body = await request.body()
    request_params = parse_qs(request_body.decode())
    update_call_status_url: str = request.query_params.get("update_call_status_url", None)
    callback_call_id: str = request.query_params.get("callback_call_id", None)

    call_sid = request_params.get("CallSid", [None])[0]
    call_status = request_params.get("CallStatus", [None])[0]
    call_ended = False

    if call_status in ["completed", "failed", "no-answer"]:
        call_ended = True

    try:
        if update_call_status_url:
            logger.info(
                f"Update call status URL: {update_call_status_url}", call_id=callback_call_id
            )
            url = update_call_status_url.format(callback_call_id)
            request_body = {
                "call_id": callback_call_id,
                "status": call_status,
                "call_provider": "twilio",
                "call_provider_call_id": call_sid,
            }

            async with create_http_client_session() as session:
                async with session.patch(
                    url,
                    json=request_body,
                ) as response:
                    if response.status == 200:
                        response_json = await response.json()
                        res_message = response_json.get("message", "no message found")
                    else:
                        response_text = await response.text()
                        res_message = f"{response_text}"
                    res_message = res_message.replace("{", "").replace("}", "")
                    logger.info(
                        f"Ringing callback Response status: {response.status}, Response body: {res_message}",
                        call_id=callback_call_id,
                    )

        # Handle websocket closure if call has ended
        if call_ended:
            try:
                if callback_call_id:
                    websocket = websocket_connections.get(callback_call_id)
                    if websocket and websocket.application_state != WebSocketState.DISCONNECTED:
                        await websocket.close()
                        logger.info(
                            f"WebSocket connection closed for callback_call_id: {callback_call_id}",
                            call_id=callback_call_id,
                        )
                        # del websocket_connections[callback_call_id]
            except Exception as e:
                logger.warning("Websocket might be already closed", call_id=callback_call_id)

    except Exception as e:
        logger.error(
            "Exception occurred in updating status call back in ring_call", call_id=callback_call_id
        )

    return PlainTextResponse("", status_code=200)


@router.post("/ring_call")
async def ring_call(request: Request):
    request_body = await request.body()
    update_call_status_url: str = request.query_params.get("update_call_status_url", None)
    callback_call_id: str = request.query_params.get("callback_call_id", None)
    logger.info(f"Ring Request body: {request_body}", call_id=callback_call_id)
    parsed_body = parse_qs(request_body.decode())
    call_uuid = parsed_body.get("CallUUID", [None])[0]
    logger.info(f"Ringing: Call UUID: {call_uuid}", call_id=callback_call_id)
    """
    Request body: b'CallStatus=ringing&CallUUID=38cb006a-e25d-4455-9862-27550dbea7e9&CallerName=&Direction=outbound&Event=Ring&From=%2B918035735900&ParentAuthID=MAZJNLNJIYNWMZYZHIMM&RequestUUID=38cb006a-e25d-4455-9862-27550dbea7e9&SessionStart=2024-10-25+14%3A13%3A35.846244&To=919494865411'
    """
    try:
        if update_call_status_url:
            # Parse the request body to extract CallUUID
            parsed_body = parse_qs(request_body.decode())
            call_uuid = parsed_body.get("CallUUID", [None])[0]
            logger.info(
                f"Update call status URL: {update_call_status_url}", call_id=callback_call_id
            )
            url = update_call_status_url.format(callback_call_id)
            async with create_http_client_session() as session:
                async with session.patch(
                    url,
                    json={
                        "call_id": callback_call_id,
                        "status": "ringing",
                        "call_provider": "plivo",
                        "call_provider_call_id": call_uuid,
                    },
                ) as response:
                    if response.status == 200:
                        response_json = await response.json()
                        res_message = response_json.get("message", "no message found")
                    else:
                        response_text = await response.text()
                        res_message = f"{response_text}"
                    res_message = res_message.replace("{", "").replace("}", "")
                    logger.info(
                        f"Ringing callback Response status: {response.status}, Response body: {res_message}",
                        call_id=callback_call_id,
                    )
    except Exception as e:
        logger.error(
            "Exception occurred in updating status call back in ring_call", call_id=callback_call_id
        )
    return PlainTextResponse("", status_code=200)


@router.get("/plivo/transfer_xml")
async def plivo_transfer_xml(target: str = Query(...)):
    """Generates Plivo XML to dial a number or SIP endpoint for call transfer."""
    logger.info(f"Generating transfer XML for target: {target}")
    # Basic check for SIP URI format (adjust regex as needed)
    if re.match(r"^sip:.*@.*", target):
        xml_content = f"""
            <Response>
                <Dial>
                    <Sip>{target}</Sip>
                </Dial>
            </Response>"""
    else:
        # Assume it's a PSTN number
        xml_content = f"""
            <Response>
                <Dial>
                    <Number>{target}</Number>
                </Dial>
            </Response>"""
    logger.debug(f"Generated XML: {xml_content}")
    return HTMLResponse(xml_content.strip(), media_type="application/xml")


@router.websocket("/ws")
async def websocket_endpoint(
    websocket: WebSocket,
    callback_call_id: str = Query(None),
):
    await websocket.accept()
    try:
        msg = await websocket.receive_json()
        stream_id = None
        call_id = None
        telephony_provider = None
        print("here is the", callback_call_id)
        if msg.get("event") == "connected":
            print("i am here in Twilio")
            # Twilio: consume the next 'start' event
            msg = await websocket.receive_json()
            if msg.get("event") != "start":
                raise ValueError(f"Expected 'start' event, got {msg.get('event')}")
            start = msg["start"]
            stream_id = start["streamSid"]
            call_id = start["callSid"]
            # Extract customParameters for callback_call_id
            custom = start.get("customParameters", {})
            print("here is the custom parameters", custom)
            callback_call_id = custom.get("callback_call_id")
            telephony_provider = "twilio"

        elif msg.get("event") == "start":
            print("i am here in plivo")
            # Plivo: single 'start' event flow
            start = msg["start"]
            stream_id = start["streamId"]
            call_id = start["callId"]
            telephony_provider = "plivo"

        websocket_connections[callback_call_id] = websocket

        logger.info("WebSocket connection accepted", call_id=callback_call_id)

        if not stream_id:
            raise ValueError("Stream ID not found in connection data")

        logger.info("Stream ID: {}".format(stream_id), call_id=callback_call_id)

        # logger.info("call_id is here :{}".format(call_id), call_id=callback_call_id)
        if not call_id:
            raise ValueError("Call ID not found in connection data")

        call_config = await get_call_config(callback_call_id)
        call_config["telephony_provider"] = telephony_provider

        # Run the bot with the established WebSocket connection and stream ID
        await run_bot(
            websocket, call_id, stream_id, callback_call_id, call_config, redis_client
        )  # Pass redis_client

    except WebSocketDisconnect as e:
        if e.code == 1000:
            logger.info("WebSocket closed normally", call_id=callback_call_id)
        else:
            logger.warning("WebSocket closed abnormally: {}", str(e), call_id=callback_call_id)
    except Exception as e:
        logger.exception(
            "Unhandled error in websocket_endpoint: {}", str(e), call_id=callback_call_id
        )
    finally:
        websocket_connections.pop(callback_call_id, None)


@router.websocket("/ws/asterisk")
async def asterisk_ws(
    websocket: WebSocket,
    call_id: str = Query(...),
    encoding: str = Query("pcmu"),  # "pcmu" or "pcm16"
    tenant: str = Query("default"),
    provider: str = Query(None),  # Ubona provider
    ubona_did: str = Query(None),  # Ubona DID
    ubona_cli: str = Query(None),  # Ubona CLI
):
    await websocket.accept()
    logger.info(f"WS /ws/asterisk connected; call_id={call_id}, encoding={encoding}")

    try:
        # 1) Wait for "start" message from the bridge (with timeout)
        msg = await asyncio.wait_for(websocket.receive_text(), timeout=5.0)
        print(f"Raw message received from Asterisk bridge: {msg}")

        # Clean and parse JSON message
        try:
            # Strip whitespace and newlines that might cause parsing issues
            clean_msg = msg.strip()
            start = json.loads(clean_msg)
        except json.JSONDecodeError as e:
            print(f"Failed to parse JSON from Asterisk bridge: {e}, raw message: {repr(msg)}")
            logger.error(
                "Failed to parse JSON from Asterisk bridge",
                call_id=call_id,
            )
            await websocket.close()
            return

        # Debug: Log the complete start message
        # print(f"Asterisk WS start message: {json.dumps(start, indent=2)}")

        if start.get("event") != "start":
            logger.error(
                f"/ws/asterisk: did not receive 'start' within 5s, got: {start.get('event')}"
            )
            await websocket.close()
            return

        # Debug: Log available sources for call_id extraction
        variables = start.get("variables", {})
        app_args = start.get("app_args")
        channel_id = start.get("channel_id")

        print(
            f"Call ID extraction sources - variables: {variables}, app_args: {app_args}, query_call_id: {call_id}, channel_id: {channel_id}",
        )

        # Extract call_id from start message - try multiple sources
        # Priority: X_CALL_ID variable > app_args[0] > query param > channel_id
        start_call_id = None
        extraction_source = None

        if variables and "X_CALL_ID" in variables:
            start_call_id = variables["X_CALL_ID"]
            extraction_source = "X_CALL_ID variable"
        elif app_args:
            start_call_id = app_args[0] if isinstance(app_args, list) else app_args
            extraction_source = "app_args"
        elif call_id:
            start_call_id = call_id
            extraction_source = "query parameter"
        else:
            start_call_id = channel_id or call_id
            extraction_source = "channel_id fallback"

        final_call_id = start_call_id or call_id

        # logger.info(
        #     f"Call ID extracted: '{final_call_id}' from {extraction_source}", call_id=final_call_id
        # )

        await websocket.send_text(json.dumps({"event": "started", "streamId": final_call_id}))
        logger.info(
            f"STARTED call_id={final_call_id} encoding={encoding}",
            call_id=final_call_id,
        )
        websocket_connections[final_call_id] = websocket

        # Detect if this is a Ubona call using UBONA_PROVIDER channel variable set by dialplan
        is_ubona_call = False

        if provider or provider == "ubona":
            is_ubona_call = True
            from_number = ubona_cli.strip()
            to_number = ubona_did.strip()

            logger.info(
                f"Detected Ubona call - DID: {from_number}, CLI: {to_number}",
                call_id=final_call_id,
            )

            if not from_number or not to_number:
                logger.error(
                    f"No from_number or to_number found for Ubona call", call_id=final_call_id
                )
                await websocket.close(code=1008)  # Policy Violation
                return

        # Get call config - for Ubona calls, fetch from backend first
        call_config = None
        if is_ubona_call:
            # For Ubona calls, make backend API call to get call config
            try:
                url = f"{api_config.CALLING_BACKEND_URL}/calling/inbound"

                logger.info(
                    f"Making backend API call for Ubona - from: {from_number}, to: {to_number}",
                    call_id=final_call_id,
                )

                async with create_http_client_session() as session:
                    async with session.post(
                        url,
                        json={
                            "from_number": from_number,
                            "to_number": to_number,
                            "call_sid": final_call_id,
                            "calling_source": UBONA,
                        },
                    ) as response:
                        response.raise_for_status()
                        call_details = await response.json()
                        call_config = call_details.get("call_config")

                        if call_config:
                            # Store call config for future reference
                            await set_call_config(final_call_id, call_config)
                            logger.info(
                                f"Retrieved and stored call config for Ubona call",
                                call_id=final_call_id,
                            )
                        else:
                            logger.warning(
                                f"No call_config in backend response for Ubona call",
                                call_id=final_call_id,
                            )

            except Exception as e:
                logger.error(
                    f"Failed to get Ubona call config from backend: {e}", call_id=final_call_id
                )
                await websocket.close(code=1008)  # Policy Violation
                return
        else:
            # For regular Asterisk calls, get from Redis cache
            call_config = await get_call_config(final_call_id)

        if not call_config:
            logger.error(f"No call_config for {final_call_id}; closing")
            await websocket.close(code=1008)  # Policy Violation
            return

        call_config["telephony_provider"] = ASTERISK
        call_config["record"] = True  # Enable recording by default for Asterisk

        await run_bot(
            websocket, final_call_id, final_call_id, final_call_id, call_config, redis_client
        )

    except asyncio.TimeoutError:
        logger.error("Timeout waiting for start event from Asterisk bridge", call_id=call_id)
        await websocket.close()
    except WebSocketDisconnect as e:
        if e.code == 1000:
            logger.info("WebSocket closed normally", call_id=call_id)
        else:
            logger.warning("WebSocket closed abnormally: {}", str(e), call_id=call_id)
    except Exception as e:
        traceback.print_exc()  # full stack trace
        logger.exception("Unhandled error in websocket_endpoint: {}", str(e))
    finally:
        websocket_connections.pop(call_id, None)


@router.post("/plivo_hangup_callback")
async def plivo_hangup_callback(
    request: Request, update_call_status_url: str = Query(None), callback_call_id: str = Query(None)
):
    """Sample request.body()
    Request body: b'ALegRequestUUID=64d3290a-87a6-46b4-a6e2-20f5f4e07a02&ALegUUID=64d3290a-87a6-46b4-a6e2-20f5f4e07a02&AnswerTime=2024-09-26+14%3A05%3A18&BillDuration=120&BillRate=0.005&CallStatus=completed&CallUUID=64d3290a-87a6-46b4-a6e2-20f5f4e07a02&Direction=outbound&Duration=66&EndTime=2024-09-26+14%3A06%3A23&Event=Hangup&From=917658035735900&HangupCause=NORMAL_CLEARING&HangupCauseCode=4000&HangupCauseName=Normal+Hangup&HangupSource=Callee&ParentAuthID=MAZJNLNJIYNWMZYZHIMM&RequestUUID=64d3290a-87a6-46b4-a6e2-20f5f4e07a02&STIRAttestation=Not+Applicable&STIRVerification=Not+Applicable&SessionStart=2024-09-26+08%3A35%3A10.910772&StartTime=2024-09-26+14%3A05%3A08&To=91773345553974342&TotalCost=0.01000'
    """
    # add any post call hangup processing
    request_body = await request.body()
    logger.info(
        "Plivo hangup callback request body for call_id: {} is {}".format(
            callback_call_id, request_body
        ),
        call_id=callback_call_id,
    )
    parsed_body = parse_qs(request_body.decode())
    call_uuid = parsed_body.get("CallUUID", [None])[0]
    try:
        if update_call_status_url:
            url = update_call_status_url.format(callback_call_id)
            call_status = parsed_body.get("CallStatus", [None])[0]
            call_sub_status = parsed_body.get("HangupCauseName", [None])[0]
            if call_sub_status and "XML" in call_sub_status:
                call_sub_status = "Normal Hangup"
            logger.info(
                "Status update payload: url {}, callback_call_id {}, call_status {}, call_uuid {}",
                str(url),
                str(callback_call_id),
                str(call_status),
                str(call_uuid),
                call_id=callback_call_id,
            )
            async with create_http_client_session() as session:
                async with session.patch(
                    url,
                    json={
                        "call_id": callback_call_id,
                        "status": call_status,
                        "sub_status": call_sub_status,
                        "call_provider": "plivo",
                        "call_provider_call_id": call_uuid,
                    },
                ) as response:
                    response.raise_for_status()
                    if response.status == 200:
                        response_json = await response.json()
                        res_message = response_json.get("message", "no message found")
                    else:
                        response_text = await response.text()
                        res_message = f"{response_text}"
                    # Remove curly braces from the message
                    res_message = res_message.replace("{", "").replace("}", "")

    except Exception as e:
        # logger.exception("Error in hangup callback", flush=True, call_id=callback_call_id)
        logger.exception(f"Error in hangup callback: {e}", call_id=callback_call_id)

    try:
        if callback_call_id:
            websocket = websocket_connections.get(callback_call_id)
            if websocket and websocket.application_state != WebSocketState.DISCONNECTED:
                await websocket.close()
                logger.info(
                    f"WebSocket connection closed for callback_call_id: {callback_call_id}",
                    call_id=callback_call_id,
                )
                # del websocket_connections[callback_call_id]
    except Exception as e:
        logger.warning("Websocket might be already closed", call_id=callback_call_id)

    return PlainTextResponse("", status_code=200)
    """
    User cut the call: b'AnswerTime=&BillDuration=0&BillRate=0.005&CallStatus=busy&CallUUID=672b0b3f-e4b9-46e7-8fa9-3b48c7da8683&Direction=outbound&Duration=0&EndTime=2024-10-22+16%3A41%3A21&Event=Hangup&From=%2B918035735900&HangupCause=USER_BUSY&HangupCauseCode=3010&HangupCauseName=Busy+Line&HangupSource=Carrier&ParentAuthID=MAZJNLNJIYNWMZYZHIMM&RequestUUID=672b0b3f-e4b9-46e7-8fa9-3b48c7da8683&STIRAttestation=Not+Applicable&STIRVerification=Not+Applicable&SessionStart=2024-10-22+11%3A10%3A48.129660&StartTime=2024-10-22+16%3A40%3A48&To=919494865411&TotalCost=0.00000'
    We ended the call due to timeout: b'ALegRequestUUID=cc32f844-e376-4dd7-b514-d55553f8f854&ALegUUID=cc32f844-e376-4dd7-b514-d55553f8f854&AnswerTime=2024-10-22+18%3A01%3A01&BillDuration=60&BillRate=0.005&CallStatus=completed&CallUUID=cc32f844-e376-4dd7-b514-d55553f8f854&Direction=outbound&Duration=8&EndTime=2024-10-22+18%3A01%3A09&Event=Hangup&From=918035735900&HangupCause=NORMAL_CLEARING&HangupCauseCode=4010&HangupCauseName=End+Of+XML+Instructions&HangupSource=Plivo&ParentAuthID=MAZJNLNJIYNWMZYZHIMM&RequestUUID=cc32f844-e376-4dd7-b514-d55553f8f854&STIRAttestation=Not+Applicable&STIRVerification=Not+Applicable&SessionStart=2024-10-22+12%3A30%3A58.640040&StartTime=2024-10-22+18%3A00%3A57&To=919494865411&TotalCost=0.00500'
    Call Statuses:
    in-progress
    The call was answered and is in progress. Calls with this status can be terminated using the Hangup API.

    completed
    The call was completed, terminated either by the Hangup API or by one of the parties in the call.

    ringing
    The call is ringing. This status is sent to the Ring URL.

    no-answer
    The call was not answered.

    busy
    The called line is busy.

    cancel
    The call was canceled by the caller.

    timeout
    There was a timeout while connecting your call, caused by either an issue with one of the terminating carriers or network lag in our system
    """


@router.get("/transcript/{call_id}")
async def get_call_transcript(call_id: str):
    try:
        transcript = await get_transcript_text(call_id)
        if transcript:
            return {"status": "success", "transcript": transcript}
        else:
            raise HTTPException(status_code=404, detail="Transcript not found")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/transcript_url/{call_id}")
async def get_call_transcript_url(call_id: str):
    try:
        transcript_url = get_transcript_url(call_id)
        if transcript_url:
            return {"status": "success", "transcript": transcript_url}
        else:
            raise HTTPException(status_code=404, detail="Transcript not found")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# This is for external clients
@router.websocket("/ext/ws")
async def external_websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    logger.info("WebSocket connection accepted")
    call_id = None  # Initialize call_id
    try:
        # Wait for the initial connection message
        start_event = await websocket.receive_json()
        call_id = start_event.get("start").get("call_sid")
        logger.info(f"Start event received: {start_event}", call_id=call_id)
        if start_event.get("event") != "start":
            raise ValueError("Expected 'start' event not received")

        # Extract the stream ID from the connection data
        stream_id = start_event.get("start").get("stream_sid")
        call_config = start_event.get("call_config")
        call_config["tts_provider"] = "elevenlabs"
        call_config["stt_provider"] = "deepgram"
        call_config["llm_model"] = "gpt-4o-mini"
        call_config["mute_during_intro"] = True
        call_config["telephony_provider"] = "custom"
        if not stream_id:
            raise ValueError("Stream ID not found in connection data")

        logger.info(f"Stream ID: {stream_id}", call_id=call_id)
        websocket_connections[call_id] = websocket
        if not call_id:
            raise ValueError("Call ID not found in connection data")

        # call_config = await get_call_config(callback_id)

        # Run the bot with the established WebSocket connection and stream ID
        await run_bot(
            websocket, call_id, stream_id, call_id, call_config, redis_client
        )  # Pass redis_client

    except Exception as e:
        logger.error(f"Error in WebSocket connection: {str(e)}", flush=True, call_id=call_id)
        await websocket.close()
    finally:
        # Ensure the WebSocket is removed from the dictionary when closed
        if call_id and call_id in websocket_connections:
            del websocket_connections[call_id]
            logger.info(f"Removed connection {call_id} from tracking.", call_id=call_id)


@router.post("/exotel/call")
async def make_exotel_call(request: Request):  # Renamed function to avoid conflict
    try:
        call_details = await request.json()
        print(f"make_call request body:{call_details}")
        callback_call_id = call_details.get("call_id")
        call_config_validator(call_details.get("call_config"))
        # Exotel API details
        exotel_sid = api_config.EXOTEL_SID
        exotel_api_key = api_config.EXOTEL_API_KEY
        exotel_api_token = api_config.EXOTEL_API_TOKEN
        # Default to Singapore region
        exotel_region = getattr(api_config, "EXOTEL_REGION", "api.exotel.com")
        app_id = api_config.APP_ID
        # Construct the Exotel API URL
        exotel_api_url = f"https://{exotel_api_key}:{exotel_api_token}@{exotel_region}/v1/Accounts/{exotel_sid}/Calls/connect.json"
        exotel_flow_url = f"http://my.exotel.com/{exotel_sid}/exoml/start_voice/{app_id}"

        time_limit = call_details.get("call_config").get("time_limit", "180")
        encoded_call_id = urllib.parse.quote(callback_call_id)

        update_call_status_url = call_details.get("update_call_status_url")
        encoded_update_call_status_url = urllib.parse.quote(update_call_status_url)
        payload = {
            "From": call_details.get("recipient_phone_number"),
            # Assuming you have a caller_id field
            "CallerId": call_details.get("from"),
            "Url": exotel_flow_url,  # Assuming you have a field for the Exotel flow URL
            "TimeLimit": time_limit,  # Optional
            # Add /pc prefix to callback URL
            # Construct callback URL with the new prefix
            "StatusCallback": f"{ngrok_url}/pc/v1/exotel/callback?update_call_status_url={encoded_update_call_status_url}&callback_call_id={encoded_call_id}",
            "CustomField": callback_call_id,  # Optional
        }
        await set_call_config(callback_call_id, call_details.get("call_config"))
        logger.info(f"Exotel api url {exotel_api_url}", call_id=callback_call_id)
        # Make the API call to Exotel using aiohttp
        async with create_http_client_session() as session:
            async with session.post(exotel_api_url, data=payload) as response:
                if response.status == 200:
                    response_json = await response.json()
                    logger.info(f"Exotel API response: {response_json}")
                    call_sid = response_json["Call"]["Sid"]
                    logger.info(
                        f"Exotel call initiated successfully. Call SID: {call_sid}",
                        call_id=callback_call_id,
                    )
                    return {"status": "success", "call_sid": call_sid}
                else:
                    error_message = await response.text()
                    logger.error(f"Error initiating Exotel call: {error_message}")
                    raise HTTPException(status_code=response.status, detail=error_message)
    except HTTPException as e:
        logger.exception("Exception occurred in make_call", call_id=callback_call_id)
        raise e  # Re-raise the HTTPException to send the same status code and message
    except Exception as e:
        logger.exception("Exception occurred in make_call", call_id=callback_call_id)
        raise HTTPException(status_code=500, detail="Internal Server Error")


@router.websocket("/exotel/ws")
async def exotel_websocket_endpoint(
    websocket: WebSocket,
    update_call_status_url: str = Query(None),
    callback_call_id: str = Query(None, alias="CustomField"),
):
    await websocket.accept()
    logger.info(f"WebSocket connection accepted for {callback_call_id}")
    try:
        # print("Query Parameters:")
        # print("callback_call_id:", callback_call_id)
        # query_params = websocket.query_params
        # for key, value in query_params.items():
        #     print(f"{key}: {value}")
        # if callback_call_id:
        #     websocket_connections[callback_call_id] = websocket
        # Wait for the initial connection message
        connected_event = await websocket.receive_json()
        if connected_event.get("event") != "connected":
            raise ValueError("Expected 'connected' event not received")
        start_event = await websocket.receive_json()
        logger.info(f"Start event received: {start_event} for {callback_call_id}")
        if start_event.get("event") != "start":
            raise ValueError("Expected 'start' event not received")
        callback_call_id = next(iter(start_event.get("start").get("custom_parameters")))
        websocket_connections[callback_call_id] = websocket

        # Extract the stream ID from the connection data
        stream_id = start_event.get("start").get("stream_sid")
        if not stream_id:
            raise ValueError("Stream ID not found in connection data")

        logger.info(f"Stream ID: {stream_id}")

        call_id = start_event.get("start").get("call_sid")
        if not call_id:
            raise ValueError("Call ID not found in connection data")

        call_config = await get_call_config(callback_call_id)

        log_config = {k: v for k, v in call_config.items() if k != "prompt"} if call_config else {}
        logger.info(f"Call config {log_config}")
        call_config["telephony_provider"] = "exotel"

        # Run the bot with the established WebSocket connection and stream ID
        await run_bot(
            websocket, call_id, stream_id, callback_call_id, call_config, redis_client
        )  # Pass redis_client

    except WebSocketDisconnect as e:
        if e.code == 1000:
            logger.info("WebSocket closed normally", call_id=callback_call_id)
        else:
            logger.warning("WebSocket closed abnormally: {}", str(e), call_id=callback_call_id)
    except Exception as e:
        logger.exception(
            "Unhandled error in exotel_websocket_endpoint: {}", str(e), call_id=callback_call_id
        )
    finally:
        websocket_connections.pop(callback_call_id, None)


@router.get("/exotel/inbound")
async def exotel_inbound_call(request: Request):
    start_time = time.time()  # Track API start time
    # example get request from exotel
    """ "GET /exotel/inbound?client=exotel_practo&language=hi-IN&CallSid=4da7816ddc3ce46766600c37b576197a&
    CallFrom=07905057363&CallTo=08047359269&Direction=incoming&Created=Thu%2C+10+Jul+2025+17%3A23%3A17&
    DialWhomNumber=&HangupLatencyStartTimeExocc=&HangupLatencyStartTime=&digits=%22%22&From=07905057363&
    To=08047359269&CurrentTime=2025-07-10+17%3A23%3A23 HTTP/1.1"
    """
    call_sid = None
    try:
        request_query = request.query_params
        call_sid = request_query.get("CallSid")
        call_from = request_query.get("CallFrom")
        call_to = request_query.get("CallTo")
        client = request_query.get("client")
        language = request_query.get("language")
        digits = request_query.get("digits")
        if digits is not None:
            digits = digits.replace('"', "").strip()

        url = f"{api_config.CALLING_BACKEND_URL}/calling/inbound"
        url = url + f"?client={client}&language={language}&digits={digits}"

        logger.info(
            f"Exotel inbound call - call_sid={call_sid}, call_from={call_from}, call_to={call_to}, client={client}, language={language}, digits={digits}, url={url}"
        )

        async with create_http_client_session() as session:
            async with session.post(
                url,
                json={"from_number": call_from, "to_number": call_to, "call_sid": call_sid},
            ) as response:
                try:
                    response.raise_for_status()
                    call_details = await response.json()
                except aiohttp.ClientResponseError as cre:
                    if 400 <= cre.status < 500:
                        logger.warning(
                            f"Returning Exotel Hangup XML due to 4xx from backend: {cre.status}"
                        )
                        return None
                    else:
                        raise

            call_config_validator(call_details.get("call_config"))
            encoded_call_sid = urllib.parse.quote(call_sid)
            # Using call_sid instead of call_id because the hangup url doesn't send call_id
            await set_call_config(call_sid, call_details.get("call_config"))

            # Add /pc prefix to the WebSocket URL path
            # Construct the WebSocket URL with the new prefix
            wss_ngrok_url = f"{ngrok_url}/pc/v1/exotel/ws"
            wss_ngrok_url = wss_ngrok_url.replace("https:", "wss:")

            wss_ngrok_url += f"?{encoded_call_sid}"

            logger.info(f"Encoded wss_ngrok_url: {wss_ngrok_url}")

            # Get record setting from call_config
            # record_locally = call_details.get("call_config", {}).get("record", False)

            # If recording locally, disable Plivo's recording
            # record_session = "false" if record_locally else "true"

            # Log API completion time
            completion_time = time.time() - start_time
            logger.info(
                f"Exotel inbound call completed - call_sid={call_sid}, completion_time={completion_time:.3f}s"
            )

            # get_call_config_url.format(callback_call_id)
            return {"url": wss_ngrok_url}
    except Exception as e:
        # Log API completion time even for failures
        completion_time = time.time() - start_time
        traceback_str = traceback.format_exc()
        logger.error(
            f"Exotel inbound call failed - call_sid={call_sid}, completion_time={completion_time:.3f}s, error={e}"
        )
        logger.exception(f"Error in exotel_inbound_call: {e} \n with traceback: {traceback_str}")
        raise HTTPException(status_code=500, detail="Internal Server Error")


@router.post("/exotel/callback")
@router.get("/exotel/callback")
async def exotel_hangup_callback(
    request: Request, update_call_status_url: str = Query(None), callback_call_id: str = Query(None)
):
    start_time = time.time()  # Track API start time
    """CallSid - an alpha-numeric unique identifier
    Status - one of: completed, failed, busy, no-answer
    RecordingUrl - link to the call recording (if it exists)
    DateUpdated - time when the call state was updated last
    b'--form-data-boundary-lebu8d9e3h8xzvhf\r\nContent-Disposition: form-data; name="CallSid"\r\n\r\n4c1888cf5d9f430b8dd424dd85aa191f\r\n--form-data-boundary-lebu8d9e3h8xzvhf\r\nContent-Disposition: form-data; name="Status"\r\n\r\ncompleted\r\n--form-data-boundary-lebu8d9e3h8xzvhf\r\nContent-Disposition: form-data; name="DateUpdated"\r\n\r\n2025-01-15 18:14:07\r\n--form-data-boundary-lebu8d9e3h8xzvhf--\r\n\r\n'
    """
    # add any post call hangup processing
    request_form = await request.form()
    request_query = request.query_params
    call_sid = request_form.get("CallSid")  # Extract call SID from form data

    logger.info(
        f"Query params: {request.query_params} \n {update_call_status_url} \n {callback_call_id}"
    )
    try:
        if update_call_status_url:
            url = update_call_status_url.format(callback_call_id)
            call_status = request_form.get("Status")
            call_sid = request_form.get("CallSid")
            logger.info(
                f"Status update payload: url {url}; callback_call_id {callback_call_id}, {call_status}, {call_sid}"
            )
            async with create_http_client_session() as session:
                async with session.patch(
                    url,
                    json={
                        "call_id": callback_call_id,
                        "status": call_status,
                        "call_provider": "exotel",
                        "call_provider_call_id": call_sid,
                    },
                ) as response:
                    logger.info(
                        "Got response for exotel_hangup_callback to backend",
                        call_id=callback_call_id,
                    )
                    if response.status == 200:
                        response_json = await response.json()
                        res_message = response_json.get("message", "no message found")
                    else:
                        response_text = await response.text()
                        res_message = f"{response_text}"
                    res_message = res_message.replace("{", "").replace("}", "")

                    # Log API completion time for first callback path
                    completion_time = time.time() - start_time
                    logger.info(
                        f"Exotel hangup callback completed - call_sid={call_sid}, completion_time={completion_time:.3f}s, response_status={response.status}, response={res_message}, callback_call_id={callback_call_id}",
                    )

        elif request.query_params.get("Direction") == "incoming":
            url = f"{api_config.CALLING_BACKEND_URL}/calling/inbound/status"
            logger.info(f"Request query for exotel inbound: {dict(request_query)}")
            call_status = request_query.get("Stream[Status]")

            if call_status:
                recording_url = request_query.get("Stream[RecordingUrl]") or request_query.get(
                    "RecordingUrl"
                )
                duration = request_query.get("Stream[Duration]") or request_query.get(
                    "DialCallDuration"
                )
                call_sid = request_query.get("CallSid")

                async with create_http_client_session() as session:
                    async with session.patch(
                        url,
                        json={
                            "call_sid": call_sid,
                            "status": call_status,
                            "call_provider": "exotel",
                            "recording_url": recording_url,
                            "duration": duration,
                        },
                    ) as response:
                        logger.info(
                            "Got response for exotel_hangup_callback to backend",
                            call_id=call_sid,
                        )
                        if response.status == 200:
                            response_json = await response.json()
                            res_message = response_json.get("message", "no message found")
                        else:
                            response_text = await response.text()
                            res_message = f"{response_text}"
                        res_message = res_message.replace("{", "").replace("}", "")

                        # Log API completion time for incoming status callback
                        completion_time = time.time() - start_time
                        logger.info(
                            f"Exotel inbound status callback completed - call_sid={call_sid}, completion_time={completion_time:.3f}s, response_status={response.status}, response={res_message}, callback_call_id={callback_call_id}"
                        )

    except Exception as e:
        # Log API completion time even for failures
        completion_time = time.time() - start_time
        logger.error(
            f"Exotel hangup callback failed - call_sid={call_sid}, callback_call_id={callback_call_id}, completion_time={completion_time:.3f}s, error={e}"
        )
        logger.exception(f"Error in hangup callback {callback_call_id}: {e}")
    try:
        if callback_call_id:
            websocket = websocket_connections.get(callback_call_id)
            if websocket and websocket.application_state != WebSocketState.DISCONNECTED:
                await websocket.close()
                logger.info(f"WebSocket connection closed for callback_call_id: {callback_call_id}")
                del websocket_connections[callback_call_id]
    except Exception as e:
        logger.warning("Websocket might be already closed", call_id=callback_call_id)

    # Log final completion time if not logged earlier (for successful cases without specific callbacks)
    if "completion_time" not in locals():
        completion_time = time.time() - start_time
        logger.info(
            f"Exotel callback completed - call_sid={call_sid}, callback_call_id={callback_call_id}, completion_time={completion_time:.3f}s"
        )

    return PlainTextResponse("", status_code=200)


@router.post("/convox/call", dependencies=[Depends(verify_x_api_key_header)])
async def make_convox_call(request: Request):
    """Initiate a ConVox call."""
    try:
        call_details = await request.json()
        print(f"ConVox make_call request body: {call_details}")
        callback_call_id = call_details.get("call_id")

        # Validate call configuration
        call_config_validator(call_details.get("call_config"))

        # ConVox API configuration
        convox_api_url = api_config.CONVOX_API_URL
        convox_api_key = api_config.CONVOX_API_KEY

        # Prepare ConVox call request
        max_call_length = call_details.get("call_config").get("max_call_length", 240)
        encoded_call_id = urllib.parse.quote(callback_call_id)

        update_call_status_url = call_details.get("update_call_status_url")

        # Set call config in Redis
        await set_call_config(callback_call_id, call_details.get("call_config"))

        # Prepare ConVox WebSocket URL
        wss_ngrok_url = ngrok_url.replace("https:", "wss:") + "/pc/v1/convox/ws"
        wss_ngrok_url += f"?callback_call_id={encoded_call_id}"

        # ConVox API call payload
        convox_payload = {
            "from": call_details.get("from"),
            "to": call_details.get("recipient_phone_number"),
            "webhook_url": wss_ngrok_url,
            "max_duration": max_call_length,
            "callback_url": f"{ngrok_url}/pc/v1/convox/callback?callback_call_id={encoded_call_id}",
        }

        # Add status callback URL if provided
        if update_call_status_url:
            encoded_update_call_status_url = urllib.parse.quote(update_call_status_url)
            convox_payload["status_callback"] = (
                f"{ngrok_url}/pc/v1/convox/status?update_call_status_url={encoded_update_call_status_url}&callback_call_id={encoded_call_id}"
            )

        # Make ConVox API call
        headers = {"Authorization": f"Bearer {convox_api_key}", "Content-Type": "application/json"}

        async with create_http_client_session() as session:
            async with session.post(
                convox_api_url, json=convox_payload, headers=headers
            ) as response:
                if response.status == 200:
                    response_data = await response.json()
                    call_sid = response_data.get("call_id")
                    logger.info(
                        f"ConVox call initiated successfully. Call ID: {call_sid}",
                        call_id=callback_call_id,
                    )
                    return {"status": "success", "call_id": call_sid}
                else:
                    error_message = await response.text()
                    logger.error(
                        f"Error initiating ConVox call: {error_message}", call_id=callback_call_id
                    )
                    raise HTTPException(status_code=response.status, detail=error_message)

    except HTTPException as e:
        logger.error(f"HTTPException in make_convox_call: {e}", call_id=callback_call_id)
        raise e
    except Exception as e:
        logger.error(f"Exception in make_convox_call: {e}", call_id=callback_call_id)
        raise HTTPException(status_code=500, detail="Internal Server Error")


@router.post("/asterisk/call", dependencies=[Depends(verify_x_api_key_header)])
async def make_asterisk_call(request: Request):
    """Initiate an Asterisk ARI outbound call."""
    try:
        call_details = await request.json()
        print(f"Asterisk make_call request body: {call_details}")
        call_id = call_details.get("call_id")

        # Validate call configuration
        call_config_validator(call_details.get("call_config"))

        # Extract call details
        to_number = call_details.get("recipient_phone_number")
        from_number = call_details.get("from")
        from_name = call_details.get("from_name", "Default")  # Optional display name
        endpoint = call_details.get("endpoint", "default_trunk")  # SIP trunk/endpoint
        max_call_length = call_details.get("call_config").get("max_call_length", 240)

        # Prepare ARI variables
        codec = "pcmu"

        variables = {
            "X_TENANT": call_details.get("tenant", "default"),
            "X_CODEC": codec,
            "X_SR": str(call_details.get("sample_rate", 8000)),
            "X_FROM_E164": from_number,
            "X_FROM_NAME": from_name or "",
            "CALLERID(num)": from_number,
            "X_CALL_ID": call_id,
        }

        # Add caller name if provided
        if from_name:
            variables["CALLERID(name)"] = from_name

        # Build caller ID for ARI
        caller_id = from_number if not from_name else f"{from_name} <{from_number}>"

        # Handle E.164 format for tabby endpoints (remove + prefix)
        formatted_number = to_number
        if "tabby" in endpoint.lower() and to_number.startswith("+"):
            formatted_number = to_number[1:]

        # Build dial URI - assuming PJSIP/{number}@{endpoint} format
        dial_uri = f"PJSIP/{formatted_number}@{endpoint}"

        # Debug logging
        logger.debug("Prepared ARI variables: {}", variables, call_id=call_id)
        logger.debug(
            f"ARI call params - endpoint: {dial_uri}, app: {api_config.ASTERISK_ARI_APP}, caller_id: {caller_id}, app_args: {call_id}",
            call_id=call_id,
        )

        # Set call config in Redis with codec information
        call_config = call_details.get("call_config", {})
        call_config["codec"] = codec
        await set_call_config(call_id, call_config)

        # Initialize retry mechanism with configured parameters
        retry_handler = RetryWithExponentialBackoff(
            max_attempts=1,
            initial_delay=api_config.TELEPHONY_RETRY_INITIAL_DELAY,
            max_delay=api_config.TELEPHONY_RETRY_MAX_DELAY,
            exponential_base=api_config.TELEPHONY_RETRY_EXPONENTIAL_BASE,
        )

        # Async Asterisk ARI call
        async def make_ari_call():
            return await create_asterisk_call(
                ari_url=api_config.ASTERISK_ARI_URL,
                username=api_config.ASTERISK_ARI_USER,
                password=api_config.ASTERISK_ARI_PASS,
                endpoint=dial_uri,
                app=api_config.ASTERISK_ARI_APP,
                caller_id=caller_id,
                variables=variables,
                app_args=call_id,  # Pass call_id as app argument
                timeout=max_call_length,
            )

        # Execute with retry logic
        asterisk_response = await retry_handler.execute(
            make_ari_call,
            retryable_exceptions=(AsyncAsteriskARIError,),
        )

        logger.info(
            f"Asterisk ARI call originated successfully to {to_number} (Channel: {asterisk_response.get('channel_id')})",
            call_id=call_id,
        )

        return {"status": "success", "channel_id": asterisk_response.get("channel_id")}

    except HTTPException as e:
        logger.error(f"HTTPException in make_asterisk_call: {e}", call_id=call_id)
        raise e
    except CircuitBreakerError:
        logger.error(f"Circuit breaker open - Asterisk ARI unavailable", call_id=call_id)
        raise HTTPException(status_code=503, detail="Asterisk service temporarily unavailable")
    except AsyncAsteriskARIError as e:
        logger.error(f"Asterisk ARI error in make_asterisk_call: {e}", call_id=call_id)

        # Handle timeout errors specially
        if hasattr(e, "error_code") and e.error_code in ["TIMEOUT", "CLIENT_ERROR"]:
            logger.warning(f"Call may have succeeded despite timeout error", call_id=call_id)
            raise HTTPException(
                status_code=202, detail="Call initiated - outcome uncertain due to timeout"
            )

        # Map ARI errors to appropriate HTTP status codes
        if e.status_code >= 500:
            raise HTTPException(status_code=503, detail="Asterisk service error")
        elif e.status_code == 429:
            raise HTTPException(status_code=429, detail="Rate limit exceeded, please retry later")
        elif e.status_code >= 400:
            raise HTTPException(status_code=400, detail=f"Invalid request: {e.message}")
        else:
            raise HTTPException(status_code=500, detail="Asterisk service error")
    except Exception as e:
        print(traceback.format_exc())
        logger.error(f"Unexpected exception in make_asterisk_call: {e}", call_id=call_id)
        raise HTTPException(status_code=500, detail="Internal Server Error")


@router.websocket("/convox/ws")
async def convox_websocket_endpoint(
    websocket: WebSocket,
):
    """ConVox WebSocket endpoint for real-time audio streaming."""
    await websocket.accept()
    logger.info(f"ConVox WebSocket connection accepted")

    # Initialize variables to avoid UnboundLocalError
    call_id = None
    final_call_id = None
    start_event = None

    try:
        connection_event = await websocket.receive_json()
        logger.info(f"ConVox first event received: {connection_event}")

        event_type = connection_event.get("event") or connection_event.get("event_type")

        if event_type == "connected":
            call_id = connection_event.get("callid")
            caller = connection_event.get("caller")
            if caller and caller.startswith("+"):
                caller = caller[1:]

            start_event = await websocket.receive_json()
            logger.info(f"ConVox start event received: {start_event}")

            if start_event.get("event") != "start":
                raise ValueError(
                    f"Expected 'start' event after connection, got '{start_event.get('event')}'"
                )

        elif event_type == "start":
            start_event = connection_event
            logger.info(f"ConVox start event received as first event: {start_event}")

            start_details = start_event.get("start", {})
            call_id = start_details.get("callId")

        elif event_type == "connected":
            start_event = await websocket.receive_json()
            logger.info(f"ConVox start event received after connected: {start_event}")

            if start_event.get("event") != "start":
                raise ValueError(
                    f"Expected 'start' event after connected, got '{start_event.get('event')}'"
                )

            start_details = start_event.get("start", {})
            call_id = start_details.get("callId") or start_details.get("call_id")

        else:
            logger.warning(f"Unexpected first event type: {event_type}, treating as start event")
            start_event = connection_event
            start_details = start_event.get("start", {})
            call_id = start_details.get("callId") or connection_event.get("callid")

        # Extract details from start event
        start_details = start_event.get("start", {})
        stream_id = start_details.get("streamId")

        final_call_id = start_details.get("callId", start_details.get("call_id", call_id))

        final_callback_id = final_call_id

        if not final_call_id:
            raise ValueError("Call ID not found in ConVox events")

        # Store WebSocket connection
        websocket_connections[final_callback_id] = websocket

        to_number = "04035616646"
        from_number = start_details.get("caller", "unknown")
        # Remove + from the caller number if present
        if from_number and from_number.startswith("+"):
            from_number = from_number[1:]

            logger.info(
                f"calling backend API with from_number={from_number}, to_number={to_number}, call_sid={final_call_id}"
            )

        try:
            backend_url = f"{api_config.CALLING_BACKEND_URL}/calling/inbound"
            payload = {
                "from_number": from_number,
                "to_number": to_number,
                "call_sid": final_call_id,
                "calling_source": "convox",
            }

            logger.info(f"Backend request: POST {backend_url} with payload: {payload}")

            async with create_http_client_session() as session:
                async with session.post(backend_url, json=payload) as response:
                    response_text = await response.text()
                    logger.info(f"backend response: status={response.status}, body={response_text}")

                    if response.status == 200:
                        call_details = await response.json()
                        logger.info(f"backend call_details: {call_details}")

                        # Store call_config in Redis for this call
                        call_config = call_details.get("call_config", {})
                        await set_call_config(final_callback_id, call_config)
                        logger.info(f"ConVox stored call_config in Redis: {call_config}")
                    else:
                        logger.warning(
                            f"backend API returned {response.status}: {response_text}, using default config"
                        )
                        call_config = {}
        except Exception as e:
            logger.error(f"failed to get call config from backend: {e}")

        # Ensure telephony provider is set for all configs
        if call_config and "telephony_provider" not in call_config:
            call_config["telephony_provider"] = "convox"

        logger.info(
            f"ConVox Stream ID: {stream_id}, Call ID: {final_call_id}", call_id=final_call_id
        )

        # Send success response to ConVox for start event
        await websocket.send_json(
            {
                "status": "success",
                "message": "call_start event has been received and call session initiated",
            }
        )

        # Extract the actual call_config if it's nested
        if isinstance(call_config, dict) and "call_config" in call_config:
            actual_call_config = call_config["call_config"]
            if "telephony_provider" not in actual_call_config:
                actual_call_config["telephony_provider"] = "convox"
        else:
            actual_call_config = call_config

        # Run the bot with ConVox WebSocket connection
        await run_bot(
            websocket, final_call_id, stream_id, final_callback_id, actual_call_config, redis_client
        )

    except WebSocketDisconnect as e:
        if e.code == 1000:
            logger.info(
                "ConVox WebSocket closed normally",
                call_id=final_call_id or "unknown",
            )
            if final_call_id:
                await update_call_status(final_call_id, "completed", "convox")
        else:
            logger.warning(
                f"ConVox WebSocket closed abnormally: {e}",
                call_id=final_call_id or "unknown",
            )
            if final_call_id:
                await update_call_status(
                    final_call_id,
                    "failed",
                    "convox",
                    f"WebSocket closed abnormally: {e}",
                )
    except Exception as e:
        logger.exception(
            f"Error in ConVox WebSocket endpoint: {e}",
            call_id=final_call_id or "unknown",
        )
        if final_call_id:
            await update_call_status(final_call_id, "failed", "convox", f"Exception: {e}")
    finally:
        if final_call_id:
            await delete_call_config(final_call_id)
            websocket_connections.pop(final_call_id, None)
            logger.info(
                f"ConVox cleanup completed for call_id: {final_call_id}", call_id=final_call_id
            )


@router.post("/convox/callback")
async def convox_callback(
    request: Request,
    callback_call_id: str = Query(None),
):
    """Handle ConVox call status callbacks."""
    try:
        logger.info(f"ConVox callback for call_id: {callback_call_id}")
        request_body = await request.json()
        logger.info(f"ConVox callback for call_id: {callback_call_id}, body: {request_body}")

        call_status = request_body.get("status")
        call_id = request_body.get("call_id", callback_call_id)

        # Handle different call statuses
        if call_status in ["completed", "failed", "no-answer", "busy"]:
            # Call has ended, clean up
            await delete_call_config(callback_call_id)

            # Close WebSocket connection if still active
            if callback_call_id in websocket_connections:
                websocket = websocket_connections[callback_call_id]
                await websocket.close()
                del websocket_connections[callback_call_id]
                logger.info(f"ConVox WebSocket connection closed for {callback_call_id}")

        return {"status": "success"}

    except Exception as e:
        logger.error(f"Error in ConVox callback: {e}", call_id=callback_call_id)
        return {"status": "error", "message": str(e)}


@router.post("/convox/status")
async def convox_status_callback(
    request: Request,
    update_call_status_url: str = Query(None),
    callback_call_id: str = Query(None),
):
    """Handle ConVox call status updates."""
    try:
        request_body = await request.json()
        logger.info(f"ConVox status callback for call_id: {callback_call_id}, body: {request_body}")

        call_status = request_body.get("status")
        call_id = request_body.get("call_id", callback_call_id)

        # Forward status update to backend if URL provided
        if update_call_status_url:
            url = update_call_status_url.format(callback_call_id)

            status_payload = {
                "call_id": callback_call_id,
                "status": call_status,
                "call_provider": "convox",
                "call_provider_call_id": call_id,
            }

            async with create_http_client_session() as session:
                async with session.patch(url, json=status_payload) as response:
                    if response.status == 200:
                        response_json = await response.json()
                        logger.info(
                            f"ConVox status update successful: {response_json}",
                            call_id=callback_call_id,
                        )
                    else:
                        response_text = await response.text()
                        logger.error(
                            f"ConVox status update failed: {response_text}",
                            call_id=callback_call_id,
                        )

        return {"status": "success"}

    except Exception as e:
        logger.error(f"Error in ConVox status callback: {e}", call_id=callback_call_id)
        return {"status": "error", "message": str(e)}


@router.post("/cache_test_mp3")
async def put_file_on_redis_api():
    """API to cache test_cache.mp3 in Redis using put_file_on_redis."""
    global redis_client
    mp3_path = os.path.join(os.path.dirname(__file__), "utils", "test_cache_new.mp3")
    text = "Hello! bro, wassup."
    try:
        # put_file_on_redis expects a filename, not bytes
        key = await put_file_on_redis(redis_client, text, mp3_path)
    except Exception as e:
        logger.error(f"Failed to cache mp3 file: {e}")
        raise HTTPException(status_code=500, detail="Failed to cache MP3 file.")
    return {"redis_key": key}


@router.get("/get_tts_file")
async def get_tts_file_api(text: str = Query(...)):
    """API endpoint to retrieve a cached TTS file from Redis and save it locally."""
    print("text", text)
    global redis_client
    if not redis_client:
        raise HTTPException(status_code=503, detail="Redis client not available")

    try:
        file_path = await get_tts_file_from_redis(redis_client, text)
        if file_path:
            return {"status": "success", "file_path": file_path}
        else:
            # Distinguish between "not found" and other errors if needed
            # For now, assume None means not found in cache
            raise HTTPException(
                status_code=404, detail=f"TTS data for the provided text not found in cache."
            )
    except HTTPException as e:
        # Re-raise HTTPExceptions directly
        raise e
    except Exception as e:
        logger.error(f"Error retrieving TTS file from Redis: {e}")
        raise HTTPException(status_code=500, detail="Failed to retrieve TTS file from Redis.")


@router.get("/status")
async def get_pod_status():
    """Get current pipecat deployment pod status and update calling agent backend using async Kubernetes client."""

    global k8s_client

    # Check if Kubernetes client is available
    if k8s_client is None:
        logger.error("Kubernetes client not initialized")
        raise HTTPException(status_code=500, detail="Kubernetes client not available")

    try:
        namespace = "default"
        label_selector = "app.kubernetes.io/name=dv-pipecat"

        try:
            # Use async Kubernetes client
            pods_response = await k8s_client.list_namespaced_pod(
                namespace=namespace, label_selector=label_selector
            )

            # Count running and ready pods
            active_pods = 0
            total_pods = len(pods_response.items)

            for pod in pods_response.items:
                pod_status = pod.status
                phase = pod_status.phase
                conditions = pod_status.conditions or []

                # Check if pod is Running and Ready
                is_running = phase == "Running"
                is_ready = any(
                    condition.type == "Ready" and condition.status == "True"
                    for condition in conditions
                )

                if is_running and is_ready:
                    active_pods += 1

            logger.info(f"Found {total_pods} total pods, {active_pods} running and ready")
        except async_client.ApiException as e:
            logger.error(f"Kubernetes API error: {e}")
            raise HTTPException(status_code=500, detail=f"Failed to get pod status: {e}")
    except Exception as e:
        logger.error(f"Error getting pod status: {e}")
        raise HTTPException(status_code=500, detail="Failed to get pod status")

    # Send concurrency update to calling agent backend
    try:
        calling_agent_url = api_config.CALLING_BACKEND_URL
        update_url = f"{calling_agent_url}/admin/global/pods"
        update_payload = {"pods": active_pods}

        # Send POST request to calling agent backend with authentication
        headers = {"X-ADMIN-API-KEY": api_config.ADMIN_API_KEY}

        async with create_http_client_session() as session:
            async with session.patch(update_url, json=update_payload, headers=headers) as response:
                if response.status == 200:
                    response_json = await response.json()
                    logger.info(f"Successfully updated calling agent backend: {response_json}")
                else:
                    response_text = await response.text()
                    logger.error(f"Failed to update calling agent backend: {response_text}")
    except Exception as e:
        logger.error(f"Error updating calling agent backend: {e}")
        # Don't fail the endpoint if backend update fails

    return {"pods": active_pods}


# WebRTC endpoints - only available in development/local
if api_config.ENVIRONMENT in ["development", "local"]:

    @router.post("/api/offer")
    async def webrtc_offer(request: dict):
        """WebRTC offer endpoint following foundational SmallWebRTC pattern"""
        try:
            from pipecat.transports.network.webrtc_connection import (
                IceServer,
                SmallWebRTCConnection,
            )
            import uuid

            # Create WebRTC connection
            ice_servers = [IceServer(urls="stun:stun.l.google.com:19302")]
            webrtc_connection = SmallWebRTCConnection(ice_servers)
            await webrtc_connection.initialize(sdp=request["sdp"], type=request["type"])

            # Generate call ID
            call_id = f"webrtc_{uuid.uuid4().hex[:8]}"

            # Default WebRTC call config
            call_config = {
                "telephony_provider": "smallwebrtc",
                # "llm_provider": "google",
                # "llm_model": "gemini-2.5-flash-lite",
                "llm_provider": "azure",
                "llm_model": "gpt-5-nano",
                # "llm_provider": "groq",
                # "llm_model": "openai/gpt-oss-120b",
                # "stt_provider": "deepgram",
                # "stt_model": "nova-2",
                # "stt_provider": "speechmatics",
                "stt_provider": "elevenlabs",
                "tts_provider": "google",
                "voice": "Chirp3-HD-Charon",
                # "language": "en-US",
                "intro_message": "Hey whats your name?",
                "prompt": "You are Monica from Cred and can speak in Hindi and English based on the response language used by the user. Just converse with the user in the language of the user. If the conversation reaches a natureal conclusion only then use the function end_call to hang up.. Note: If the user asks you to wait 'stay_on_line(30, 'Okay I'll wait')' to notify user that you're waiting and to wait for  30s. Also, if in case you dont need to say/reply anything to the user just send empty string('').",
                "mute_during_intro": True,
                "language": "hi-IN",
                "advanced_vad": True,
                "idle_timeout_warning": 10,
                "idle_timeout_end": 20,
                "record": True,
            }

            # Store call config
            await set_call_config(call_id, call_config)

            # Start bot in background
            asyncio.create_task(
                run_bot_webrtc(webrtc_connection, call_id, call_config, redis_client)
            )

            logger.info(f"WebRTC connection established for call_id: {call_id}")
            return webrtc_connection.get_answer()

        except ImportError:
            raise HTTPException(
                status_code=500,
                detail="SmallWebRTC not available. Install with: pip install 'pipecat-ai[smallwebrtc]'",
            )
        except Exception as e:
            logger.error(f"WebRTC offer error: {e}")
            raise HTTPException(status_code=500, detail=str(e))

    @router.get("/webrtc")
    async def webrtc_test_page():
        """Simple WebRTC test page based on foundational example"""
        try:
            from pipecat_ai_small_webrtc_prebuilt.frontend import SmallWebRTCPrebuiltUI

            # If the prebuilt UI is available, redirect to it
            return RedirectResponse(url="/client/")
        except ImportError:
            # Fallback to simple test page
            html = """<!DOCTYPE html>
<html><head><title>WebRTC Test - Ringg Chatbot</title></head>
<body>
<h1>WebRTC Test</h1>
<p>Install SmallWebRTC prebuilt UI for full testing:</p>
<code>pip install pipecat-ai-small-webrtc-prebuilt</code>
<p>Then visit <a href="/client/">/client/</a></p>
<p>Or use the foundational example at <code>examples/foundational/04-transports-small-webrtc.py</code></p>
</body></html>"""
            return HTMLResponse(html)


@router.get("/live")
async def live():
    # Always 200 unless the process is truly broken
    return {"status": "live"}


@router.get("/ready")
async def ready():
    # Fail readiness when draining so the pod is removed from Service/NEG
    try:
        draining_flag = Path("/tmp/DRaining").exists()
    except Exception:
        draining_flag = False
    if is_shutting_down or draining_flag:
        return JSONResponse({"status": "draining"}, status_code=HTTP_503_SERVICE_UNAVAILABLE)
    return {"status": "ready"}


# Internal drain endpoint used by Kubernetes preStop hook.
# Not mounted under /pc/v1 to avoid public exposure via Ingress path rules.
@app.get("/drain/start")
async def start_drain():
    global is_shutting_down
    if not is_shutting_down:
        logger.info("Drain requested via /drain/start; entering shutdown mode")
        is_shutting_down = True
    # Create a file flag so all workers/processes see the drain state
    try:
        Path("/tmp/DRaining").touch()
    except Exception as e:
        logger.warning(f"Failed to create drain flag file: {e}")
    return {"status": "draining"}


# Include the router without the prefix for backward compatibility
app.include_router(router)
# Include the router with the /pc/v1 prefix
app.include_router(router, prefix="/pc/v1")

if __name__ == "__main__":
    print("Executing __main__ block")
    print(f"ENVIRONMENT value: {api_config.ENVIRONMENT}")

    environment = getattr(api_config, "ENVIRONMENT", "development")
    reload = environment == "development" or environment == "local"
    workers = 2 if environment == "production" else 1
    uvicorn.run(
        "server:app",
        host="0.0.0.0",
        port=8765,
        reload=reload,
        workers=workers,
        timeout_graceful_shutdown=DOCKER_KILL_TIMEOUT - 10,
    )
