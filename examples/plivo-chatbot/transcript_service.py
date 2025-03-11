import os
import sys
import json
import aioboto3
from botocore.exceptions import ClientError
from loguru import logger
from dotenv import load_dotenv
import aiofiles

load_dotenv(override=True)

# Initialize aioboto3 session
session = aioboto3.Session(
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    region_name=os.getenv("AWS_REGION", "us-east-1"),
)

BUCKET_NAME = os.getenv("S3_BUCKET_NAME")
FOLDER = "call-transcripts"


async def store_transcript(call_id: str, transcript: list):
    # Filter out system messages
    filtered_transcript = (
        transcript[1:] if transcript and transcript[0].get("role") == "system" else transcript
    )
    # Use this? if item.get('role') != 'tool' and 'tool_calls' not in item

    try:
        # Convert transcript to JSON string
        transcript_json = json.dumps(filtered_transcript, ensure_ascii=False)

        async with session.client("s3") as s3:
            # Upload to S3
            await s3.put_object(
                Bucket=BUCKET_NAME,
                Key=f"{FOLDER}/{call_id}.json",
                Body=transcript_json,
                ContentType="application/json",
            )
        return True
    except Exception as e:
        logger.error(f"Error storing transcript in S3: {str(e)}")
        # Fallback to local storage
        try:
            temp_file_path = f"/tmp/{call_id}.json"
            async with aiofiles.open(temp_file_path, mode="w", encoding="utf-8") as f:
                await f.write(transcript_json)
            logger.info(f"Transcript stored locally at: {temp_file_path}")
        except Exception as local_error:
            logger.error(f"Failed to store transcript locally: {str(local_error)}")
        return False


async def get_transcript_text(call_id: str):
    try:
        async with session.client("s3") as s3:
            # Get object from S3
            response = await s3.get_object(Bucket=BUCKET_NAME, Key=f"{FOLDER}/{call_id}.json")
            # Read and parse JSON content
            async with response["Body"] as stream:
                data = await stream.read()
                transcript = json.loads(data.decode("utf-8"))
                return transcript
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":
            return None
        logger.error(f"Error retrieving transcript from S3: {str(e)}")
        return None
    except Exception as e:
        logger.error(f"Unexpected error retrieving transcript: {str(e)}")
        return None


def get_transcript_url(call_id: str) -> str:
    """
    Returns the S3 URL for the transcript
    """
    region = os.getenv("AWS_REGION", "us-east-1")
    return f"https://{BUCKET_NAME}.s3.{region}.amazonaws.com/{FOLDER}/{call_id}.json"
