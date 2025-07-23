# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a fork of Pipecat (dv-pipecat-ai) - an open-source Python framework for building real-time voice and multimodal conversational AI agents. The project orchestrates audio/video, AI services, transports, and conversation pipelines with a focus on ultra-low latency interactions.

## Key Architecture Components

### Core Architecture
- **Frames**: Discrete chunks of data (text, audio, images) or control flow indicators
- **FrameProcessors**: Process frames through a `process_frame` method, can transform data or interact with AI services
- **Pipelines**: Chain frame processors together, allowing upstream/downstream frame flow
- **Transports**: Provide input/output frame processors for WebRTC, WebSocket, and other connections

### Main Source Structure
- `src/pipecat/` - Core framework code
- `src/pipecat/services/` - AI service integrations (LLM, TTS, STT, etc.)
- `src/pipecat/transports/` - Transport implementations (Daily, WebRTC, WebSocket)
- `src/pipecat/processors/` - Frame processing components
- `src/pipecat/frames/` - Frame definitions and protobuf schemas
- `src/pipecat/utils/` - Utilities including tracing, text processing, logging

## Common Development Commands

### Setup and Installation
```bash
# Install development dependencies
pip install -r dev-requirements.txt

# Install pre-commit hooks
pre-commit install

# Install package in editable mode with optional dependencies
pip install -e ".[daily,cartesia,openai,silero,deepgram,azure,elevenlabs,google]"
```

### Setup thpugh docker 

```bash
# Build the wheel
pip install build
python -m build

# Build the Docker image
docker build -t ringg-chatbot -f examples/ringg-chatbot/Dockerfile .


#Before running the container, you'll likely need to set up environment variables in .env

# Run the Docker container
docker run -p 8765:8765 --env-file examples/ringg-chatbot/.env ringg-chatbot
```


### Testing
```bash
# Run all tests
pytest

# Run specific test with coverage
pytest tests/test_specific.py -v
```

### Code Quality
```bash
# Format code (run this before commits)
ruff format

# Check code style and imports
ruff check --select I

# Run pre-commit checks
./scripts/pre-commit.sh
```

### Building and Distribution
```bash
# Build package
python -m build

# Upload to PyPI (requires access to dv account)
twine upload dist/*
```

## Ringg-Chatbot Production Implementation

The `examples/ringg-chatbot/` directory contains a comprehensive production-ready voice AI chatbot built on the Pipecat framework. This implementation demonstrates enterprise-grade features for telephony integration and real-time conversational AI.

### Architecture Overview

#### System Components

**1. FastAPI WebSocket Server (`server.py`)**
- Handles HTTP REST endpoints for call management
- Manages WebSocket connections for real-time audio streaming
- Integrates with multiple telephony providers (Plivo, Twilio, Exotel)
- Provides health checks and transcript management
- Implements graceful shutdown with call completion handling

**2. Core Bot Engine (`bot.py`)**
- Orchestrates the complete conversational AI pipeline
- Manages frame processing through Pipecat processors
- Handles dynamic service initialization (LLM, TTS, STT)
- Implements advanced features like VAD, call recording, and language switching
- Provides extensible tool/function calling system

**3. Service Layer Architecture**
- **LLM Services**: OpenAI, Azure, Google, Groq integration with context management
- **TTS Services**: Azure, ElevenLabs, Google, Deepgram, Cartesia with voice cloning and caching
- **STT Services**: Azure, Deepgram, Gladia with multi-language support and vocabulary enhancement
- **RAG Integration**: Weaviate vector database for knowledge retrieval
- **Caching Layer**: Redis-based caching for TTS segments and call configurations

#### Call Flow Architecture

**Inbound Call Process:**
1. **Telephony Provider Webhook** → Receives call initiation (Plivo/Twilio/Exotel)
2. **Backend Validation** → Validates caller and retrieves call configuration
3. **WebSocket Establishment** → Creates streaming connection for audio
4. **Pipeline Initialization** → Sets up frame processors based on call_config
5. **Conversation Loop** → Processes audio frames through the pipeline
6. **Call Termination** → Cleanup, transcript generation, and status updates

**Outbound Call Process:**
1. **API Request** → Receives call request with configuration
2. **Provider Integration** → Initiates call through telephony provider
3. **Callback Handling** → Manages call status updates (ringing, answered, completed)
4. **Stream Setup** → Establishes WebSocket for audio processing
5. **Bot Activation** → Starts conversation with intro message
6. **Conversation Management** → Handles the complete interaction flow

#### Advanced Frame Processing Pipeline

**Input Pipeline:**
```
WebSocket Input → STT Mute Strategy → Speech-to-Text → 
Voicemail Detection → Hold Detection → Filler Audio → 
DTMF Input → User Idle Detection → Transcript Processing → 
Context Aggregation → LLM Processing
```

**Output Pipeline:**
```
LLM Response → Text-to-Speech → Bot Speaking Monitor → 
Audio Buffer (if recording) → Transcript Processing → 
Context Aggregation → WebSocket Output
```

#### Dynamic Configuration System

**Call Configuration (`call_config`):**
- **LLM Settings**: Provider, model, temperature, custom prompts
- **Voice Settings**: TTS provider, voice ID, language, speed, pitch
- **STT Settings**: Provider, language, vocabulary, model selection
- **Behavior Settings**: Intro message, timeout values, recording options
- **Advanced Features**: VAD parameters, hold detection, voicemail detection
- **Tool Integration**: RAG settings, function calling, language switching

### Key Production Features

#### Multi-Provider Telephony Integration
- **Plivo**: Primary provider with advanced streaming and DTMF support
- **Twilio**: Alternative provider with status callback handling
- **Exotel**: Regional provider support with custom flows
- **Universal WebSocket**: Consistent audio streaming across all providers

#### Enterprise-Grade Audio Processing
- **Real-time Processing**: 8kHz/16kHz audio with minimal latency
- **Voice Activity Detection**: Silero VAD with custom parameters
- **Audio Recording**: Local PCM recording with S3 upload
- **Noise Reduction**: Optional filtering for improved speech recognition
- **Audio Caching**: Redis-based TTS caching with template support

#### Advanced TTS Caching System
- **Segment-Based Caching**: Caches individual text segments for reuse
- **Template Caching**: Dynamic message templates with variable substitution
- **Multi-Provider Support**: Works across different TTS providers
- **Audio Format Optimization**: Automatic resampling and compression

#### Intelligent Conversation Management
- **Context Preservation**: Maintains conversation history across interactions
- **Function Calling**: Extensible tool system for external integrations
- **Language Switching**: Dynamic language detection and TTS voice switching
- **Interruption Handling**: Natural conversation flow with bot interruption
- **Idle Management**: Configurable timeouts with warning callbacks

#### RAG Knowledge Integration
- **Weaviate Integration**: Vector database for knowledge retrieval
- **Dynamic Knowledge Base**: Multiple knowledge bases per call
- **Query Processing**: Intelligent query reformulation and context injection
- **Response Integration**: Seamless knowledge injection into conversations

### Development Setup
```bash
# Navigate to ringg-chatbot
cd examples/ringg-chatbot

# Install dependencies
pip install -r requirements.txt

# Set up environment variables
cp .env.example .env
# Edit .env with your API keys

# Run locally
python server.py
```

### Docker Deployment
```bash
# Build from root directory
sudo docker build -t ringg-chatbot -f examples/ringg-chatbot/Dockerfile .

# Run container with environment file
sudo docker run -p 8765:8765 --env-file examples/ringg-chatbot/.env ringg-chatbot
```

### Production Configuration

#### Environment Management
- **Local Development**: `.env` file with development settings
- **Kubernetes Deployment**: Mounted secrets for secure credential management
- **Environment Detection**: Automatic configuration loading based on deployment context

#### Monitoring and Observability
- **Health Checks**: `/healthcheck` endpoint for load balancer integration
- **Graceful Shutdown**: Waits for active calls to complete before termination
- **Transcript Management**: S3-based transcript storage and retrieval
- **Call Tracking**: Comprehensive logging with call ID correlation

#### Scalability Features
- **Stateless Design**: Each call is independent for horizontal scaling
- **Redis Session Management**: Shared state for load-balanced deployments
- **Async Processing**: Non-blocking operations throughout the pipeline
- **Resource Management**: Configurable timeouts and connection limits

## Development Guidelines

### Code Style
- Uses Ruff for formatting and linting (PEP 8 compliant, 100 char line length)
- Google-style docstrings for documentation
- Type hints required for all public APIs

### Testing Requirements
- Write tests for all new functionality
- Use pytest with asyncio support
- Test coverage reporting available

### Optional Dependencies
The framework uses optional dependencies for AI services. Install only what you need:
- `anthropic`, `openai`, `google` for LLM services
- `daily`, `livekit` for WebRTC transports
- `deepgram`, `cartesia` for speech services
- `silero` for voice activity detection

### Audio Processing
- Supports multiple audio formats and sample rates
- Built-in resampling with soxr/resampy
- VAD (Voice Activity Detection) with Silero
- Audio filtering (Krisp, Koala, noisereduce)

## Production Considerations

### Performance
- Framework designed for ultra-low latency (<200ms)
- Async/await throughout for non-blocking operations
- Smart turn detection for natural conversations
- Efficient audio processing pipelines

### Monitoring
- OpenTelemetry support for tracing
- Sentry integration for error tracking
- Built-in metrics collection
- Debug logging observers available

### Deployment
- Docker support with multi-stage builds
- Kubernetes manifests in `k8s/` directory
- Ansible playbooks for automated deployment
- Environment-specific configurations