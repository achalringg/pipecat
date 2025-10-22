# CLAUDE.md - Ringg Chatbot Development Guide

This file provides comprehensive guidance for working with the ringg-chatbot codebase, a production-ready telephony AI system built on Pipecat.

## Quick Start

```bash
# Navigate to the project directory
cd examples/ringg-chatbot

# Install dependencies
pip install -r requirements.txt

# Set up environment variables
cp env.example .env
# Edit .env with your API keys and configuration

# Run the server
python server.py

# For development with hot reload
ENVIRONMENT=development python server.py
```

## System Architecture

### Core Components Overview

The ringg-chatbot is a **real-time voice AI system** with these primary components:

1. **FastAPI Server** (`server.py`) - HTTP/WebSocket server handling telephony webhooks
2. **Bot Engine** (`bot.py`) - Core Pipecat-based conversation pipeline
3. **Utility Modules** (`utils/`) - Modular AI service integrations
4. **LLM Functions** (`utils/llm_functions/`) - Advanced conversation capabilities
5. **RAG System** (`rag/`) - Knowledge base integration with Weaviate
6. **Transport Layer** - Real-time WebSocket audio streaming

### Request Flow
```
Telephony Provider → FastAPI Server → WebSocket Connection → 
Bot Pipeline (STT → LLM → TTS) → Audio Output → Provider
```

## Configuration Management

### Environment Configuration (`env_config.py`)
Supports dual configuration modes:
- **Production**: Kubernetes secrets mounting (`/etc/secrets/`)
- **Development**: Local `.env` files

### Key Configuration Categories
```python
# Core AI Services
OPENAI_API_KEY           # OpenAI GPT models
AZURE_OPENAI_API_KEY     # Azure OpenAI services
ELEVENLABS_API_KEY       # ElevenLabs TTS
DEEPGRAM_API_KEY         # Deepgram STT

# Telephony Providers
PLIVO_AUTH_ID            # Plivo voice calls
TWILIO_ACCOUNT_SID       # Twilio integration
EXOTEL_SID              # Exotel regional support

# Infrastructure
REDIS_URL               # Caching and session storage
S3_BUCKET_NAME          # Transcript/recording storage
WEAVIATE_CLUSTER_URI    # Vector database for RAG
```

## File Structure & Key Modules

### Core Files
- **`server.py`** - FastAPI application with webhook handlers
- **`bot.py`** - Main bot implementation and pipeline orchestration
- **`env_config.py`** - Environment configuration management

### Utility Modules (`utils/`)
- **`llm.py`** - Multi-provider LLM initialization (OpenAI, Azure, Google, Groq)
- **`stt.py`** - Speech-to-Text with vocabulary customization
- **`tts.py`** - Text-to-Speech with caching and audio formatting
- **`pipeline.py`** - Pipeline component setup (VAD, DTMF, fillers)
- **`transcript.py`** - Real-time transcription and S3 storage
- **`callbacks.py`** - Event handlers (idle timeout, call termination)

### LLM Functions (`utils/llm_functions/`)
Advanced conversation capabilities:
- **`query_kb.py`** - RAG knowledge base queries
- **`call_transfer.py`** - Live call transfer functionality
- **`switch_language.py`** - Dynamic language switching
- **`dtmf_output.py`** - DTMF tone generation
- **`wait_for_dtmf.py`** - DTMF input collection
- **`end_call_handler.py`** - Graceful call termination

### RAG System (`rag/`)
- **`weaviate_client.py`** - Async Weaviate client with connection pooling
- **`helpers.py`** - Query processing and result formatting

### Templates (`templates/`)
XML templates for telephony providers:
- **`plivo-stream.xml`** - Plivo WebSocket streaming configuration
- **`twilio-stream.xml`** - Twilio media streaming setup

## Development Patterns

### Provider Abstraction Pattern
```python
# Initialize services based on configuration
def initialize_llm_service(call_config):
    provider = call_config.get("llm_provider", "openai")
    if provider == "openai":
        return OpenAILLMService(api_key=api_config.OPENAI_API_KEY)
    elif provider == "azure":
        return AzureOpenAILLMService(...)
    # etc.
```

### Function Registration Pattern
```python
# Dynamic LLM function registration
if "query_kb" in context:
    llm.register_function("query_kb", query_knowledge_base)
    tool_candidates.append((query_kb_tool, "query_kb"))
```

### Caching Pattern
```python
# Redis-based caching with async context
async def get_with_cache(key, fetch_function, ttl=3600):
    cached = await redis_client.get(key)
    if cached:
        return json.loads(cached)
    result = await fetch_function()
    await redis_client.setex(key, ttl, json.dumps(result))
    return result
```

### Error Handling Pattern
```python
try:
    # Business logic
    await process_request()
except HTTPException as e:
    logger.error(f"HTTP error: {e}", call_id=call_id)
    raise e  # Preserve HTTP status codes
except Exception as e:
    logger.error(f"Unexpected error: {e}", call_id=call_id)
    raise HTTPException(status_code=500, detail="Internal Server Error")
```

## Common Development Tasks

### Adding a New LLM Function
```python
# 1. Create function file in utils/llm_functions/
# utils/llm_functions/my_function.py
async def my_function_handler(call_id, args):
    # Implementation
    return {"result": "success"}

my_function_tool = {
    "type": "function",
    "function": {
        "name": "my_function",
        "description": "Does something useful",
        "parameters": {"type": "object", "properties": {...}}
    }
}

# 2. Register in bot.py
from utils.llm_functions.my_function import my_function_handler, my_function_tool

if "my_function" in prompt:
    llm.register_function("my_function", my_function_handler)
    tool_candidates.append((my_function_tool, "my_function"))
```

### Adding a New AI Service Provider
```python
# 1. Add configuration in env_config.py
NEW_PROVIDER_API_KEY: str = Field(default="", env="NEW_PROVIDER_API_KEY")

# 2. Implement in utils/llm.py (or stt.py, tts.py)
def initialize_new_provider_service(call_config):
    return NewProviderService(
        api_key=api_config.NEW_PROVIDER_API_KEY,
        model=call_config.get("llm_model", "default")
    )

# 3. Update initialization logic
def initialize_llm_service(call_config):
    provider = call_config.get("llm_provider")
    if provider == "new_provider":
        return initialize_new_provider_service(call_config)
```

### Configuring Call Behavior
```python
# Call configuration example
call_config = {
    "llm_provider": "openai",
    "llm_model": "gpt-4o-mini",
    "stt_provider": "deepgram",
    "tts_provider": "elevenlabs",
    "tts_voice": "Naina",
    "language": "hi-IN",
    "use_rag": True,
    "knowledge_base_id": "customer_support",
    "max_call_length": 300,
    "idle_timeout_warning": 30,
    "idle_timeout_end": 60,
    "record": True,
    "mute_during_intro": True,
    "filler_config": {
        "enable_filler_words": True,
        "filler_frequency": 0.2
    }
}
```

## Telephony Integration

### Webhook Endpoints
- **`/inbound_call`** - Handle incoming calls from providers
- **`/ws`** - WebSocket endpoint for real-time audio streaming
- **`/plivo_hangup_callback`** - Call termination handling
- **`/call`** - Initiate outbound calls (POST with API key)

### WebSocket Audio Flow
```python
# Telephony provider streams audio via WebSocket
websocket → bot pipeline → STT → LLM → TTS → websocket → provider
```

#### WebSocket Protocol Details

**Twilio WebSocket Message Formats:**

*Incoming Messages (from Twilio):*
```json
// Connection Event
{"event": "connected", "protocol": "Call", "version": "1.0.0"}

// Start Event  
{"event": "start", "start": {"streamSid": "MZ...", "callSid": "CA...", "customParameters": {"callback_call_id": "user_id"}}}

// Media Event (Audio Data)
{"event": "media", "streamSid": "MZ...", "media": {"payload": "base64_ulaw_audio"}}

// DTMF Event
{"event": "dtmf", "streamSid": "MZ...", "dtmf": {"digit": "1"}}
```

*Outgoing Messages (to Twilio):*
```json
// Clear Event (Interruption)
{"event": "clear", "streamSid": "MZ..."}

// Media Event (Audio Response)  
{"event": "media", "streamSid": "MZ...", "media": {"payload": "base64_ulaw_audio"}}
```

**Why Different Services Use Different Protocols:**

| Service Type | WebSocket Services | HTTP Services | Reason |
|-------------|-------------------|---------------|---------|
| **Telephony** | Plivo, Twilio, Exotel | None | Continuous bidirectional audio streaming |
| **STT** | Deepgram, AssemblyAI, Gladia | Google, Azure | Real-time vs batch transcription |
| **TTS** | ElevenLabs, Cartesia | Azure, OpenAI | Streaming vs request-response synthesis |
| **LLM** | OpenAI Realtime | Most providers | Direct audio vs text-based processing |

**WebSocket**: Used when continuous bidirectional streaming, ultra-low latency (<100ms), and interruption capabilities are essential.

**HTTP with Server-Sent Events**: Used for request-response patterns with token-by-token streaming, providing sufficient real-time performance (50-200ms) while maintaining stateless scalability.

### Multi-Provider Support
The system supports:
- **Plivo**: Primary provider with XML call control
- **Twilio**: TwiML-based streaming
- **Exotel**: Regional provider support

## Caching and Performance

### Redis Integration
```python
# TTS audio caching with specific format
key = f"intro_tts_{hashlib.sha256(text.encode()).hexdigest()}"
cached_audio = await redis_client.get(key)

# Multi-level caching strategy:
# Level 1: TTS Audio (24h TTL, 8kHz MP3 format)
await redis_client.setex(key, 86_400, mp3_8k_bytes)

# Level 2: Call Configuration (1h TTL)  
redis_key = f"pc_{call_id}"
await redis_client.setex(redis_key, 3600, json.dumps(call_config))

# Level 3: Function Response Caching (configurable TTL)
await cache.set(cache_key, response_json, ttl=cache_ttl)
```

**Redis Connection Configuration:**
```python
# Production setup with SSL and binary data support
redis_pool = redis.ConnectionPool.from_url(
    REDIS_URL, 
    decode_responses=False,  # Critical for binary audio data
    max_connections=20
)
```

### Performance Optimizations
- **Audio Resampling**: Automatic 8kHz conversion for telephony
- **Parallel Processing**: Concurrent API calls and audio processing
- **Connection Pooling**: Persistent database connections
- **Streaming Audio**: Direct audio streaming to prevent buffering delays

## Debugging and Monitoring

### Structured Logging
```python
# Call-specific logging with correlation IDs
bot_logger = logger.bind(call_id=callback_call_id)
bot_logger.info("Processing call", extra={"config": call_config})
```

### Health Monitoring
- **`/live` and `/pc/v1/live`** - Liveness (always 200; used by LB health checks)
- **`/ready` and `/pc/v1/ready`** - Readiness (returns 503 during drain to stop new traffic)
- **`/transcript/{call_id}`** - Retrieve call transcripts
- **`/cache_test_mp3`** - Test TTS caching functionality

### Log Levels
- **DEBUG**: Detailed execution flow
- **INFO**: Normal operations and state changes
- **WARNING**: Non-critical issues
- **ERROR**: Exceptions and failures

## Testing

### Unit Testing
```bash
# Run specific test modules
pytest tests/test_llm_functions.py
pytest tests/test_pipeline.py

# Test with coverage
pytest --cov=utils tests/
```

### Integration Testing
```bash
# Test with real providers (requires API keys)
ENVIRONMENT=test python -m pytest tests/integration/
```

### Manual Testing
```bash
# Test TTS caching
curl -X POST "http://localhost:8765/cache_test_mp3"

# Test transcript retrieval
curl "http://localhost:8765/transcript/test_call_id"
```

## Deployment

The ringg-chatbot uses a sophisticated **multi-environment Kubernetes deployment** on Google Cloud Platform. See [DEPLOYMENT.md](./DEPLOYMENT.md) for comprehensive deployment documentation.

### Quick Deployment Overview

**Environment Structure:**
- **Staging** (`dv-stage` branch) → Auto-deploy to staging cluster
- **Production Canary** (`dv-main` branch) → Auto-deploy to canary (2 replicas)  
- **Production Stable** (Manual promotion) → Promote canary to stable (60 replicas)

**Deployment Structure:**
- **Stable** → Main production deployment (60 replicas) 
- **Canary** → Test deployment (2 replicas) sharing same service
- **Manual testing** → Canary validation before promoting to stable

### Local Development
```bash
# Build container
docker build -t ringg-chatbot .

# Run with environment variables
docker run -p 8765:8765 --env-file .env ringg-chatbot
```

### Production Deployment Workflow
```bash
# 1. Deploy to staging
git push origin dv-stage

# 2. Deploy to production canary  
git push origin dv-main

# 3. Promote canary to stable (manual)
# GitHub Actions → "Promote Canary → Stable" → Run workflow
```

**Key Infrastructure Components:**
- **GKE Clusters**: Multi-region with ARM64 production nodes
- **Helm Charts**: Infrastructure as Code with environment-specific values
- **Canary Deployments**: Separate deployments for gradual rollouts
- **Google Artifact Registry**: Container image storage
- **Workload Identity**: Secure GCP authentication

## Common Issues and Solutions

### WebSocket Connection Issues
- Ensure proper `callback_call_id` parameter passing
- Check Redis connection for call configuration storage
- Verify telephony provider webhook URLs

### Audio Quality Issues
- Check sample rate conversion (8kHz for telephony)
- Verify TTS provider voice availability
- Test with different audio codecs

### LLM Function Failures
- Check API key configuration
- Verify function registration in bot pipeline
- Test function schemas and parameter validation

## Security Considerations

- **API Key Management**: Use environment variables or secret management
- **Webhook Validation**: Verify requests from telephony providers
- **Call Recording**: Ensure compliance with local regulations
- **Data Retention**: Configure appropriate TTL for cached data

## Performance Tuning

### Redis Configuration
```python
# Optimize Redis connection pool
redis_pool = redis.ConnectionPool.from_url(
    REDIS_URL, 
    max_connections=20,
    decode_responses=False  # For binary audio data
)
```

### Audio Processing
```python
# Optimize TTS caching
CACHE_COMMON_PHRASES = ["Hello", "Thank you", "Please hold"]
# Pre-cache during startup
```

## Additional Documentation

### Comprehensive Technical Guides

For deeper understanding of the underlying Pipecat framework:

- **[PIPECAT_ARCHITECTURE.md](./PIPECAT_ARCHITECTURE.md)** - Complete technical deep dive into Pipecat's frame system, pipeline architecture, AI services, and code flow patterns
- **[DEPLOYMENT.md](./DEPLOYMENT.md)** - Comprehensive deployment guide covering the multi-environment Kubernetes setup, CI/CD pipelines, and operational procedures

### Documentation Structure

This documentation is organized in layers:
- **CLAUDE.md** (this file) - Development guide for working with ringg-chatbot
- **PIPECAT_ARCHITECTURE.md** - Deep technical analysis of the underlying framework  
- **DEPLOYMENT.md** - Production deployment and operational procedures

This guide covers the essential aspects of working with the ringg-chatbot system. For additional questions, refer to the comprehensive technical documentation or the main Pipecat framework documentation.
