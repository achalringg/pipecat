import sys
from pydantic_settings import BaseSettings
from typing import Optional
import os
from dotenv import load_dotenv

if "pytest" in sys.modules:
    _ENV_FILE = "env.TEST"
else:
    _ENV_FILE = ".env"


class Config(BaseSettings):
    OPENAI_API_KEY: str = "openai_api_key"
    DEEPGRAM_API_KEY: str = "deepgram_api_key"
    ELEVENLABS_API_KEY: str = "elevenlabs_api_key"
    ELEVENLABS_VOICE_ID: str = "elevenlabs_voice_id"
    AZURE_SPEECH_API_KEY: str = "azure_speech_api_key"
    AZURE_SPEECH_REGION: str = "speech_region"
    NGROK_URL: str = "ngrok_url"
    PLIVO_AUTH_ID: str = "plivo_auth_id"
    PLIVO_AUTH_TOKEN: str = "plivo_auth_token"
    CARTESIA_API_KEY: str = "cartesia_api_key"
    AWS_ACCESS_KEY_ID: str = "aws_access_key_id"
    AWS_REGION: str = "us-east-1"
    AWS_SECRET_ACCESS_KEY: str = "aws_secret_access_key"
    S3_BUCKET_NAME: str = "s3_bucket_name"
    ENVIRONMENT: str = "environment"
    REDIS_URL: str = "redis_url"
    GLADIA_API_KEY: str = "gladia_api_key"
    GROQ_API_KEY: str = "groq_api_key"
    GEMINI_API_KEY: str = "gemini_api_key"
    WEAVIATE_CLUSTER_URI: str = "weaviate_cluster_url"
    WEAVIATE_CLUSTER_API_KEY: str = "weaviate_cluster_api_key"
    WEAVIATE_COLLECTION_NAME: str = "weaviate_collection_name"
    CALLING_BACKEND_URL: str = "calling_backend_url"
    LIVEKIT_URL: str = "livekit_url"
    LIVEKIT_API_KEY: str = "livekit_api_key"
    LIVEKIT_API_SECRET: str = "livekit_api_secret"
    CALLING_BACKEND_API_KEY: str = "callingbackend_api_key"

    class Config:
        env_file: str = _ENV_FILE
        extra = "ignore"


api_config = Config()
