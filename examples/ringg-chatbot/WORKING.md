# Ringg Chatbot - AI-Powered Voice Communication System

This project is a sophisticated AI-powered voice communication system built on top of the Pipecat framework. It provides intelligent voice agents capable of handling complex telephony operations, multilingual conversations, tool calling, and advanced audio processing features.

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Telephony Integration](#telephony-integration)
- [Core Pipeline Components](#core-pipeline-components)
- [LLM Integration](#llm-integration)
- [Speech-to-Text (STT) Services](#speech-to-text-stt-services)
- [Text-to-Speech (TTS) Services](#text-to-speech-tts-services)
- [Tool Calling System](#tool-calling-system)
- [Advanced Features](#advanced-features)
- [Multilingual Support](#multilingual-support)
- [Audio Processing & Caching](#audio-processing--caching)
- [Installation & Deployment](#installation--deployment)
- [Configuration](#configuration)
- [Usage Examples](#usage-examples)

## Architecture Overview

The Ringg chatbot is built using a modular pipeline architecture that processes audio frames through various components:

```
Telephony Provider → WebSocket → STT → LLM → TTS → Audio Output
                      ↓
              [Pipeline Processors]
                      ↓
    [Voicemail Detection, Hold Detection, Backchannel, Tools]
```

### Core Components

- **FastAPI Server** (`server.py`): Handles HTTP endpoints and WebSocket connections
- **Bot Engine** (`bot.py`): Main orchestration and pipeline construction
- **Pipeline Processors**: Various audio and conversation processing modules
- **Tool System**: Extensible function calling capabilities
- **Multi-provider Support**: Telephony, STT, TTS, and LLM providers

## Telephony Integration

The system supports multiple telephony providers with unified WebSocket handling:

### Supported Providers

1. **Plivo** (`server.py:112-129`)
   - WebSocket streaming via `/ws` endpoint
   - DTMF support for IVR interaction
   - Call transfer capabilities
   - Recording support (local or provider-side)

2. **Twilio** (`server.py:117-124`) 
   - TwiML integration
   - WebSocket media streams
   - Call status callbacks
   - Recording options

3. **Exotel** (`server.py:125-128`)
   - API-based call initiation
   - WebSocket streaming support
   - Callback handling

### Call Flow

1. **Inbound Calls**: Provider sends webhook → Server validates → Creates call config → Returns streaming XML
2. **Outbound Calls**: API endpoint (/call) receives call request with call_config → Provider API called with the callback endpoint -> Plivo callsbacks us to that endpoint with call_sid where we return the websocket connection url to connect with  → WebSocket established
3. **WebSocket Connection**: Provider connects → Bot pipeline initialized  (run_bot) → Conversation begins

### WebSocket Protocol Handling

The system handles different WebSocket protocols:

```python
# Twilio: connected → start events
if msg.get("event") == "connected":
    msg = await websocket.receive_json()  # Consume start event

# Plivo: single start event
elif msg.get("event") == "start":
    start = msg["start"]
```

## Core Pipeline Components

The bot constructs a processing pipeline with these key components:

### Pipeline Flow (`bot.py:545-627`)

```python
pipeline_steps = [
    transport.input(),           # WebSocket input
    user_idle,                  # Idle timeout handling
    stt_mute_filter,            # STT muting strategies
    stt,                        # Speech-to-text
    voicemail_detector,         # Voicemail detection
    hold_detector,              # Hold detection  
    backchannel_processor,      # Filler words
    stay_on_line_processor,     # Stay-on-line handling
    dtmf_aggregator,            # DTMF input processing
    transcript.user(),          # User transcript
    context_aggregator.user(),  # Context management
    llm,                        # Large Language Model
    tts,                        # Text-to-speech
    bot_speaking_frame_monitor, # Bot speech monitoring
    transport.output(),         # WebSocket output
    audio_buffer,               # Recording (optional)
    transcript.assistant(),     # Assistant transcript
    context_aggregator.assistant()
]
```

### Key Processors

- **STTMuteFilter**: Controls when STT is active/muted based on bot speaking state
- **UserIdleProcessor**: Handles call timeouts with warning and end callbacks
- **VoicemailDetector**: Detects voicemail prompts and adjusts behavior
- **HoldDetector**: Identifies when caller is put on hold
- **BackchannelProcessor**: Injects natural filler sounds during pauses

## LLM Integration

### Supported LLM Providers (`utils/llm.py`)

1. **OpenAI** (default)
   - GPT-4, GPT-4o, GPT-3.5-turbo models
   - Function calling support
   - Temperature control

2. **Groq** 
   - Fast inference with Llama models
   - OpenAI-compatible interface
   - Reasoning effort control

3. **Google Vertex AI**
   - Gemini models via Vertex AI
   - Project-based authentication
   - Thinking configuration

4. **Google AI Studio**
   - Direct Gemini API access
   - OpenAI-compatible interface

5. **Azure OpenAI**
   - Enterprise OpenAI deployment
   - Custom endpoints and models

### Context Management

The system uses `OpenAILLMContext` for conversation state management:

```python
context = OpenAILLMContext(messages, tools_schema)
context.call_id = call_id
context.stream_id = stream_id
context_aggregator = llm.create_context_aggregator(context)
```

## Speech-to-Text (STT) Services

### Supported STT Providers (`utils/stt.py`)

1. **Deepgram**
   - Nova-3 and Nova-2 models
   - Language-specific model selection
   - Vocabulary support (keyterms vs keywords)
   - Real-time streaming

2. **Azure Speech Services**
   - Multi-language support
   - Custom vocabulary via phrase lists
   - High accuracy for telephony

3. **Google Speech-to-Text**
   - Multiple language support
   - Automatic punctuation
   - Latest models

4. **Gladia**
   - Advanced audio processing
   - Multiple language support

### Vocabulary Enhancement

The system supports custom vocabulary for better recognition:

```python
# Nova-3 models use keyterms (no boost values)
keyterms = ["technical_term", "product_name"]

# Nova-2/phonecall models use keywords (with boost)
keywords = ["technical_term:1.5", "product_name:1.1"]
```

### Language-Specific Optimizations

- **Hindi**: Uses `nova-2` model with Hindi filler words
- **English**: Uses `nova-2-phonecall` for telephony optimization
- **Multilingual**: Supports dynamic language switching

## Text-to-Speech (TTS) Services

### Supported TTS Providers (`utils/tts.py`)

1. **Azure TTS**
   - Neural voices with SSML support
   - Speed control via rate parameter
   - Multi-language voice support
   - Additional voices for fallback languages

2. **ElevenLabs**
   - High-quality voice cloning
   - Speed, stability, and style controls
   - Custom voice models

3. **Google TTS**
   - WaveNet and neural voices
   - Chirp and Journey voice models
   - Regional language support

4. **Deepgram TTS**
   - Real-time synthesis
   - Low latency streaming

5. **Cartesia**
   - Sonic models with speed control
   - Language-specific optimizations

### Text Formatting & Preprocessing (`utils/tts.py:266-429`)

The system includes sophisticated text preprocessing for natural speech:

- **Currency**: `₹100.50` → "one hundred rupees fifty paisa"
- **Phone Numbers**: `9876543210` → "nine eight seven six five four three two one zero"
- **Dates**: `15/03/2024` → "fifteen March, two thousand twenty four"
- **Time**: `14:30` → "two thirty PM"
- **Numbers**: Smart ordinal/cardinal conversion
- **Symbols**: `@`, `#`, `%` → spoken equivalents
- **URLs/Emails**: Character-by-character pronunciation

### Voice Caching System

Redis-based TTS caching for improved performance:

```python
# Cache intro messages and frequently used phrases
await say_with_cache(tts, redis_client, use_cache, intro_message, transport, logger)
```

## RAG (Retrieval-Augmented Generation) System

### Weaviate Integration (`rag/weaviate_client.py`, `rag/weaviate_script.py`)

The system uses Weaviate as a vector database for knowledge retrieval:

#### Connection Management
```python
# Async connection with connection pooling
weaviate_client = weaviate.WeaviateAsyncClient(
    connection_params=ConnectionParams.from_params(
        http_host=api_config.WEAVIATE_HOST,
        http_port=8080,
        grpc_host=api_config.WEAVIATE_HOST,
        grpc_port=50051,
    ),
    additional_config=AdditionalConfig(timeout=Timeout(init=30, query=60, insert=120))
)
```

#### Knowledge Base Query Process (`utils/llm_functions/query_kb.py:7-49`)

1. **Vector Search**: Uses semantic similarity search against embedded documents
2. **Filtering**: Supports knowledge base ID filtering for multi-tenant scenarios
3. **Context Assembly**: Combines multiple retrieved chunks into coherent responses

```python
# Vector similarity search with filtering
collection = weaviate_client.collections.get(collection_name)
response = await collection.query.near_text(
    query=question,
    limit=4,
    filters=Filter.by_property("knowledge_base_id").equal(kb_id),
)
```

#### RAG Prompt Engineering (`rag/helpers.py:53-83`)

The system uses structured prompts for RAG responses:
- **Knowledge Base Only**: Responses limited to provided knowledge
- **Conversation History**: Context-aware responses using conversation history
- **Concise Response**: 50-word limit optimized for voice delivery
- **Fallback Handling**: "I don't know" responses for missing information

### Pre-query Phrases

60% probability of playing engagement phrases before RAG queries:
```python
if random.random() < 0.6:
    if len(pre_query_phrases) > 0:
        phrase = random.choice(pre_query_phrases)
        await tts.say(phrase)  # "Let me check that for you..."
```

## WebSocket Connection Flow & Streaming Services

### Service Architecture

The system operates with distinct service boundaries:

#### HTTP Services (`server.py`)
- **Call Initiation**: REST endpoints for outbound calls (`/call`, `/twilio/call`, `/exotel/call`)
- **Webhook Handling**: Inbound call processing (`/inbound_call`, `/exotel/inbound`)
- **Status Updates**: Call lifecycle callbacks (`/plivo_hangup_callback`, `/twilio/call_status`)
- **Health Monitoring**: System health checks (`/healthcheck`)

#### WebSocket Streaming Services (`server.py:643-710`)
- **Real-time Audio**: Bidirectional audio streaming
- **Protocol Abstraction**: Unified handling across telephony providers
- **Connection Management**: Per-call WebSocket tracking

### WebSocket Connection Lifecycle

```python
# 1. WebSocket Establishment
websocket_connections[callback_call_id] = websocket

# 2. Protocol Detection & Setup
if msg.get("event") == "connected":     # Twilio flow
    msg = await websocket.receive_json()  # Consume start event
elif msg.get("event") == "start":       # Plivo flow
    start = msg["start"]

# 3. Bot Pipeline Initialization
await run_bot(websocket, call_id, stream_id, callback_call_id, call_config, redis_client)

# 4. Connection Cleanup
finally:
    websocket_connections.pop(callback_call_id, None)
```

### Streaming Data Flow

```
[Telephony Provider] ←→ [WebSocket] ←→ [FastAPIWebsocketTransport] ←→ [Pipeline]
                                            ↓
                                    [Audio Frame Processing]
                                            ↓
                                    [STT → LLM → TTS]
```

#### Frame Types Streamed
- **Audio Frames**: Raw PCM audio data (8kHz, 16-bit, mono)
- **Transcription Frames**: Real-time speech recognition results
- **TTS Audio Frames**: Generated speech audio
- **Control Frames**: DTMF, interruption, and state management

## Memory Management & Conversation Context

### Context Aggregation (`bot.py:514-519`)

The system maintains conversation state through `OpenAILLMContext`:

```python
# Initial context setup
messages = [
    {"role": "system", "content": prompt},
    {"role": "assistant", "content": intro_message},
]
context = OpenAILLMContext(messages, tools_schema)

# Context aggregator for pipeline integration
context_aggregator = llm.create_context_aggregator(context)
```

### Memory Strategy

**Full Conversation History**: The system maintains complete conversation history rather than summarization:

1. **Message Accumulation**: All user and assistant messages are preserved
2. **Context Windows**: LLM providers handle context window management
3. **Tool Call History**: Function calls and responses are included in context
4. **System Messages**: Dynamic system messages for state changes

### Conversation Persistence (`utils/transcript.py`)

#### Real-time Transcript Management
```python
class TranscriptHandler:
    def __init__(self, logger):
        self.messages: List[TranscriptionMessage] = []
        
    async def on_transcript_update(self, processor, frame):
        for msg in frame.messages:
            self.messages.append(msg)  # Accumulate all messages
```

#### Persistent Storage
- **S3 Integration**: Conversations stored as JSON in AWS S3
- **Local Fallback**: Local storage when S3 unavailable
- **Format**: Complete conversation history with timestamps and roles

### Context Updates During Conversation

#### Dynamic Context Injection
- **Language Switching**: Context updated when language changes
- **Tool Responses**: Function results added to conversation history
- **Warning Messages**: Idle timeout warnings injected as system messages
- **Voicemail Detection**: Special system messages for voicemail scenarios

#### Memory Optimization
- **No Summarization**: Complete history maintained for conversation quality
- **Efficient Serialization**: JSON-based message storage
- **Context Preservation**: Tool call contexts preserved across interactions

## Tool Registration & Availability

### Dynamic Tool Registration (`bot.py:273-471`)

Tools are registered dynamically based on configuration and prompt analysis:

#### Registration Process
```python
# 1. Tool Discovery
tool_candidates = []
for t in deepcopy(base_tools):
    tool_candidates.append((t, t["name"], handler_function))

# 2. Conditional Registration
if "call_transfer" in prompt:
    tool_candidates.append((call_transfer_tool, "call_transfer", call_transfer_handler))

# 3. Function Registration with LLM
for tool_dict, tool_name, handler_key in tool_candidates:
    if handler_key:
        llm.register_function(tool_name, handler_map[handler_key])
```

#### Tool Schema Generation
```python
# Convert tools to OpenAI function schemas
function_schemas = [tool_json_to_function_schema(tool) for tool in all_tools]
tools_schema = ToolsSchema(standard_tools=function_schemas)
```

### Tool Availability Communication

The LLM is informed of available tools through:
1. **Function Schemas**: OpenAI-format function definitions
2. **Prompt Integration**: Tool usage instructions in system prompt
3. **Dynamic Updates**: Tools added/removed based on conversation state

## Idle Timeout Management

### Two-Stage Idle Detection (`utils/pipeline.py:69-85`)

#### Configuration
```python
if idle_timeout_warning == 0 or idle_timeout_warning == idle_timeout_end:
    user_idle = UserIdleProcessor(callback=end_callback, timeout=idle_timeout_end)
else:
    user_idle = TwoStageUserIdleProcessor(
        warning_timeout=idle_timeout_warning,  # e.g., 5 seconds
        end_timeout=idle_timeout_end,          # e.g., 10 seconds
        warning_callback=warning_callback,
        end_callback=end_callback,
    )
```

#### Timeout Flow
1. **Stage 1 - Warning** (`utils/callbacks.py:14-52`):
   - Triggers after first timeout (e.g., 5 seconds of silence)
   - Injects context-appropriate warning message
   - Considers last speaker (user vs bot) for appropriate response

2. **Stage 2 - End**:
   - Triggers after second timeout (e.g., 10 seconds total)
   - Initiates graceful call termination
   - Triggers cleanup procedures

#### Warning Message Strategy
```python
if idle_processor.last_speaker == "user":
    message = "Politely and briefly ask them to repeat as you couldn't hear"
else:
    message = "The user has been quiet. Politely ask if they're still there"
```

### Timeout Monitoring

- **Active Monitoring**: Continuous monitoring during conversation
- **Pipeline Integration**: Timeout processors integrated in audio pipeline
- **State Awareness**: Different timeouts based on conversation state
- **Graceful Degradation**: Progressive warnings before termination

## Interruption Handling

### Bot Speech Interruption

#### VAD (Voice Activity Detection) Management (`utils/frames_monitor.py`)

```python
class BotSpeakingFrameMonitor(FrameProcessor):
    async def process_frame(self, frame: Frame, direction: FrameDirection):
        if isinstance(frame, BotStoppedSpeakingFrame):
            # Switch to idle VAD parameters
            await self.push_frame(VADParamsUpdateFrame(self.vad_params_idle), FrameDirection.UPSTREAM)
        elif isinstance(frame, (BotStartedSpeakingFrame, UserStoppedSpeakingFrame)):
            # Switch to speaking VAD parameters  
            await self.push_frame(VADParamsUpdateFrame(self.vad_params_speaking), FrameDirection.UPSTREAM)
```

#### Interruption Types

1. **User Interruption**: 
   - User starts speaking while bot is talking
   - Triggers `BotInterruptionFrame`
   - Immediately stops current TTS generation

2. **System Interruption**:
   - Voicemail detection triggers interruption
   - Tool execution may interrupt ongoing speech
   - Timeout warnings interrupt current responses

#### STT Muting Strategy (`utils/pipeline.py:15-26`)

Controls when speech recognition is active:

```python
# Muting strategies
mute_strategy = {STTMuteStrategy.FUNCTION_CALL}  # Always mute during function calls

if mute_during_intro:
    mute_strategy.add(STTMuteStrategy.MUTE_UNTIL_FIRST_BOT_COMPLETE)

if mute_while_bot_speaking:
    mute_strategy.add(STTMuteStrategy.ALWAYS)  # Mute whenever bot speaks
```

#### Interruption Recovery

- **Context Preservation**: Interrupted responses don't lose conversation context
- **Natural Flow**: System resumes naturally after interruptions
- **State Management**: Pipeline state correctly updated after interruptions

### Advanced Interruption Scenarios

#### Voicemail Detection Interruption (`voicemail_detector.py:79`)
```python
# Interrupt bot when voicemail detected
await self.push_frame(BotInterruptionFrame(), FrameDirection.UPSTREAM)
```

#### Tool Execution Interruption
- Function calls can interrupt ongoing responses
- Critical for real-time interactions (DTMF, call transfer)
- Maintains conversation flow during tool execution

## Tool Calling System

### Available Tools

#### Core Tools (`utils/tools.py`)

1. **end_call**
   - Gracefully terminates conversations
   - Provides final goodbye message
   - Handles cleanup and callbacks

2. **query_knowledge_base** (RAG)
   - Searches Weaviate vector database
   - Retrieval-augmented generation
   - Context-aware responses
   - Multiple knowledge base support

#### Advanced Tools (`utils/llm_functions/`)

3. **call_transfer** 
   - Transfers calls to PSTN numbers or SIP endpoints
   - Provider-specific implementation (Plivo supported)
   - Real-time call handoff

4. **dtmf_output**
   - Sends DTMF tones during calls
   - IVR system interaction
   - Supports digits 0-9, *, #

5. **switch_language**
   - Dynamic language switching mid-conversation
   - Updates both STT and TTS settings
   - Supports English, Hindi, Telugu, Tamil, Kannada

6. **wait_for_dtmf**
   - Pauses conversation to wait for DTMF input
   - Configurable timeout
   - IVR navigation support

7. **stay_on_line**
   - Keeps caller engaged during processing
   - Background task management
   - Prevents premature hangups

8. **generic_function**
   - Custom tool integration
   - External API calls
   - Configurable response formatting

### Tool Registration (`bot.py:273-471`)

Tools are dynamically registered based on prompt content and configuration:

```python
# Tools enabled by prompt keywords
if "call_transfer" in prompt:
    tool_candidates.append((call_transfer_tool, "call_transfer", call_transfer_handler))

if "switch_language" in prompt:  
    tool_candidates.append((switch_language_tool, "switch_language", switch_language_handler))
```

## Advanced Features

### Voicemail Detection (`voicemail_detector.py`)

Automatically detects voicemail scenarios:

- **Detection Phrases**: "leave a message", "after the tone", "voicemail"
- **Behavior**: Switches to voicemail mode, provides summary, ends call
- **Integration**: Works with STT muting and VAD parameters

```python
voicemail_phrases = ["leave a message", "after the tone", "voicemail", "voice mail"]
```

### Hold Detection (`hold_detector.py`)

Identifies when callers are put on hold:

- **Detection**: "call on hold", "hold the line"
- **Threshold**: Configurable count before ending call
- **Action**: Graceful call termination after threshold

### Backchannel Processing (`backchannel.py`)

Adds natural conversation flow with filler sounds:

- **Trigger**: After transcription frames with configurable frequency
- **Audio Files**: Pre-recorded fillers in multiple languages/voices
- **Resampling**: Automatic audio format conversion to 8kHz
- **Integration**: Direct transport audio injection

### Stay-on-Line Processor (`utils/stay_on_line_processor.py`)

Manages long-running operations:

- **Background Tasks**: Keeps caller engaged during processing
- **LLM Integration**: Works with various LLM providers
- **Timeout Management**: Prevents call drops during delays

### User Idle Management

Two-stage idle detection system:

1. **Warning Stage**: Plays warning message at first timeout
2. **End Stage**: Terminates call at second timeout
3. **Configurable**: Separate timeouts for warning and end

## Multilingual Support

### Supported Languages

- **English** (en-IN, en-US): Primary language with full feature support
- **Hindi** (hi-IN): Native support with Hindi-specific processing
- **Telugu** (te-IN): Regional language support with English fallback
- **Tamil** (ta-IN): Regional language support
- **Kannada** (kn-IN): Regional language support

### Language Detection

Automatic language detection for text processing:

```python
def is_hindi(text):
    hindi_chars = re.findall(r"[\u0900-\u097F]+", text)
    hindi_chars_count = sum(len(word) for word in hindi_chars)
    threshold = 0.5
    return hindi_chars_count / len(text) > threshold if text else False
```

### Dynamic Language Switching

Runtime language switching via `switch_language` tool:

- **STT Updates**: Changes speech recognition language
- **TTS Updates**: Switches voice and language for synthesis  
- **Context Preservation**: Maintains conversation context across languages

### Localized Processing

- **Number Formatting**: Language-specific number-to-words conversion
- **Currency**: Regional currency formatting (₹ for INR, $ for USD)
- **Dates/Times**: Localized date and time formatting
- **Symbols**: Language-appropriate symbol pronunciation

## Audio Processing & Caching

### Audio Format Handling

- **Input**: 8kHz mono PCM from telephony providers
- **Processing**: Real-time audio frame processing
- **Output**: 8kHz mono PCM back to providers
- **Resampling**: Automatic sample rate conversion when needed

### Redis Caching System

TTS audio caching for performance optimization:

```python
# Cache key generation
key = f"intro_tts_{hashlib.sha256(text.encode()).hexdigest()}"

# Cached playback with frame streaming
for start in range(0, len(pcm_int16), block_size):
    chunk = pcm_int16[start : start + block_size]
    frame = TTSAudioRawFrame(audio=chunk.tobytes(), sample_rate=8_000, num_channels=1)
    await transport.output().send_audio(frame)
```

### Audio Recording

Optional local audio recording:

- **Buffer Management**: Continuous audio buffering during calls
- **File Output**: WAV format with call ID identification
- **Integration**: Non-blocking recording parallel to conversation

## Installation & Deployment

### Local Development

1. **Environment Setup**:
   ```bash
   python -m venv venv
   source venv/bin/activate  # Linux/Mac
   # or
   venv\Scripts\activate     # Windows
   ```

2. **Install Dependencies**:
   ```bash
   pip install -r dev-requirements.txt
   pip install -r examples/ringg-chatbot/requirements.txt
   
   # For local Pipecat development
   pip install --editable ".[daily,cartesia,openai,silero,deepgram,azure,elevenlabs,google]"
   ```

3. **Configuration**:
   ```bash
   cp env.example .env
   # Edit .env with your API keys and configuration
   ```

4. **Run Server**:
   ```bash
   cd examples/ringg-chatbot
   python server.py
   ```

### Docker Deployment

1. **Build Image**:
   ```bash
   sudo docker build -t ringg-chatbot -f examples/ringg-chatbot/Dockerfile .
   ```

2. **Run Container**:
   ```bash
   sudo docker run -p 8765:8765 -d ringg-chatbot
   ```

### Production Deployment

1. **Environment Variables**: Use Kubernetes secrets or environment files
2. **Redis**: External Redis instance for caching and session management
3. **Load Balancing**: Multiple instances behind load balancer
4. **Monitoring**: Health check endpoint at `/healthcheck`
5. **Graceful Shutdown**: Configurable timeout for active call completion

## Configuration

### Environment Variables (`env_config.py`)

**API Keys**:
- `OPENAI_API_KEY`: OpenAI API access
- `AZURE_SPEECH_API_KEY`: Azure Speech Services
- `ELEVENLABS_API_KEY`: ElevenLabs TTS
- `DEEPGRAM_API_KEY`: Deepgram STT
- `GROQ_API_KEY`: Groq LLM access
- `GEMINI_API_KEY`: Google AI Studio

**Telephony Providers**:
- `PLIVO_AUTH_ID`, `PLIVO_AUTH_TOKEN`: Plivo configuration
- `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`: Twilio setup
- `EXOTEL_SID`, `EXOTEL_API_KEY`: Exotel configuration

**Infrastructure**:
- `REDIS_URL`: Redis connection string
- `WEAVIATE_CLUSTER_URI`: Vector database
- `NGROK_URL`: Public webhook URL
- `CALLING_BACKEND_URL`: Backend service integration

### Call Configuration

Dynamic per-call configuration via `call_config` parameter:

```json
{
  "llm_model": "gpt-4o-mini",
  "llm_provider": "openai", 
  "llm_temperature": 0.3,
  "tts_provider": "azure",
  "tts_voice": "en-US-SaraNeural",
  "stt_provider": "deepgram",
  "stt_model": "nova-2-phonecall",
  "language": "en-IN",
  "additional_languages": ["hi-IN"],
  "prompt": "You are a helpful assistant...",
  "intro_message": "Hello! How can I help you today?",
  "max_call_length": 300,
  "voicemail_detect": true,
  "use_rag": true,
  "tools": [...],
  "vocab": ["technical_term", "product_name"],
  "filler_config": {
    "enable_filler_words": true,
    "filler_words": ["hmm", "okay"],
    "filler_frequency": 0.3
  }
}
```

## Usage Examples

### Basic Voice Assistant

```python
call_config = {
    "prompt": "You are a helpful customer service agent. Answer questions politely and use the end_call function when the conversation concludes.",
    "intro_message": "Hi! I'm your AI assistant. How can I help you today?",
    "llm_model": "gpt-4o-mini",
    "tts_provider": "azure",
    "stt_provider": "deepgram"
}
```

### Multilingual Support

```python
call_config = {
    "language": "en-IN",
    "additional_languages": ["hi-IN", "te-IN"],
    "prompt": "You are a multilingual assistant. Use the switch_language function when users ask to change languages.",
    "tts_voice": "en-IN-NeerjaNeural"
}
```

### Knowledge Base Integration

```python
call_config = {
    "use_rag": true,
    "prompt": "You are a product support agent. Use query_knowledge_base to find information about our products.",
    "kb_name_to_id_map": {
        "product_docs": "kb_001",
        "faq": "kb_002"
    }
}
```

### Call Center Features

```python
call_config = {
    "prompt": "You are a call center agent. You can transfer calls using call_transfer and send DTMF codes using dtmf_output.",
    "tools": [
        {
            "name": "check_account",
            "description": "Check customer account status",
            "parameters": {"type": "object", "properties": {"account_id": {"type": "string"}}}
        }
    ],
    "dtmf_input": {
        "timeout": 5.0,
        "digits": 4,
        "end": "#",
        "reset": "*"
    }
}
```

## Service Events & Webhook Processing

### Telephony Provider Events

The service receives various events from different telephony providers:

#### Plivo Events (`server.py`)
- **Inbound Call**: `/inbound_call` - Call initiation from Plivo webhooks
- **Call Ringing**: `/ring_call` - Call status update when ringing
- **Call Hangup**: `/plivo_hangup_callback` - Call termination events
- **WebSocket Events**: 
  - `start` - Single event containing stream and call information

#### Twilio Events (`server.py`)
- **Call Status Updates**: `/twilio/call_status` - Multiple status callbacks
  - `initiated`, `ringing`, `answered`, `completed`, `failed`, `no-answer`
- **WebSocket Events**:
  - `connected` - Initial connection establishment
  - `start` - Stream initiation with media details

#### Exotel Events (`server.py`)
- **Inbound Call**: `/exotel/inbound` - Call setup with language/client parameters
- **Call Status**: `/exotel/callback` - Call completion callbacks
- **WebSocket Events**:
  - `connected` - Connection establishment
  - `start` - Stream initiation

### WebSocket Event Flow
```python
# Twilio: Two-stage connection
if msg.get("event") == "connected":
    msg = await websocket.receive_json()  # Consume start event
    
# Plivo: Single start event  
elif msg.get("event") == "start":
    start = msg["start"]
```

## End Call Detection & Streaming Completion

### End Call Trigger Mechanisms (`utils/llm_functions/end_call_handler.py`)

#### 1. **LLM Tool Call**
- LLM calls `end_call` function with final message
- System waits for TTS completion before terminating
- Uses `BotSpeakingFrameMonitor` to detect speech completion

#### 2. **Timeout-Based Termination** (`utils/callbacks.py`)
- Two-stage idle detection triggers `end_callback`
- Voicemail detection automatically triggers termination
- Hold detection after threshold count

#### 3. **System Events**
- WebSocket disconnection
- Provider-specific hangup signals
- User hangup detection

### Streaming Completion Detection

#### Final Message Completion (`utils/llm_functions/end_call_handler.py:167-187`)
```python
async def wait_for_bot_speaking_inactivity():
    while True:
        await asyncio.sleep(0.2)
        if bot_speaking_frame_monitor.last_frame_time is None:
            continue
        elapsed = asyncio.get_event_loop().time() - bot_speaking_frame_monitor.last_frame_time
        if elapsed >= 0.5:  # 500ms of silence indicates completion
            break
    final_message_done_event.set()
```

#### Provider-Specific Termination
- **Plivo**: DELETE API call to stream endpoint
- **Twilio/Exotel**: Cancel frames sent to transport
- **All**: WebSocket cleanup and resource deallocation

### Connection Cleanup (`utils/generic_functions/cleanup.py`)
1. **Task Cancellation**: All async tasks cancelled
2. **Resource Cleanup**: Audio buffers, connections closed
3. **Transcript Storage**: Final transcript saved to S3
4. **Memory Cleanup**: Context and handler cleanup

## Model Usage by Use Case

### LLM Models (`utils/llm.py`)

#### **Conversational AI**
- **GPT-4o-mini** (default): General conversations, cost-effective
- **GPT-4o**: Complex reasoning, advanced tool calling
- **Groq + Llama**: Ultra-low latency conversations
- **Azure OpenAI**: Enterprise deployments with compliance

#### **Specialized Use Cases**
- **Google Vertex AI**: Advanced reasoning with thinking capabilities
- **Anthropic Claude**: Safety-critical applications (via OpenRouter)
- **Custom Models**: Fine-tuned models for domain-specific use cases

### STT Models (`utils/stt.py`)

#### **Deepgram Models**
- **nova-2-phonecall**: English telephony optimization
- **nova-2**: Multi-language general purpose  
- **nova-3**: Advanced models with keyterms support

#### **Language-Specific Selection**
```python
model = stt_model or ("nova-2-phonecall" if dg_lang.startswith("en") else "nova-2")
```

#### **Provider Selection by Use Case**
- **Azure**: High accuracy for enterprise
- **Deepgram**: Real-time telephony optimization
- **Google**: Multi-language support
- **Gladia**: Advanced audio processing

### TTS Models (`utils/tts.py`)

#### **Azure Neural Voices**
- **en-US-SaraNeural**: Default English voice
- **en-IN-NeerjaNeural**: Indian English accent
- **hi-IN voices**: Hindi language support

#### **ElevenLabs Models**
- **eleven_turbo_v2_5**: Fast, high-quality synthesis
- **Custom voices**: Voice cloning for brand consistency

#### **Provider Selection Logic**
- **Azure**: Default for most use cases, SSML support
- **ElevenLabs**: Premium quality, voice cloning
- **Cartesia**: Real-time streaming, Sonic models
- **Deepgram**: Ultra-low latency

## Redis Storage & Caching Levels

### Redis Configuration (`cache.py`, `server.py`)

#### **Connection Setup**
```python
# SSL-enabled Redis for production
cache = aiocache.Cache(aiocache.RedisCache, 
    endpoint=parsed_url.hostname,
    port=parsed_url.port,
    ssl=ssl_context,  # For rediss:// URLs
    password=parsed_url.password
)
```

### Caching Levels

#### **Level 1: TTS Audio Caching** (`utils/tts.py`)
```python
# Cache key generation
key = f"intro_tts_{hashlib.sha256(text.encode()).hexdigest()}"

# Storage: Compressed MP3 audio at 8kHz
await redis_client.set(key, mp3_8k_bytes, ex=86_400)  # 24 hours TTL
```

**Stored Data:**
- **Intro Messages**: Pre-generated welcome messages
- **Common Phrases**: Frequently used responses
- **Format**: 8kHz mono MP3, optimized for telephony
- **TTL**: 24 hours (86,400 seconds)

#### **Level 2: Call Configuration** (`server.py:161-165`)
```python
# Call config storage with 1-hour expiry
redis_key = f"pc_{call_id}"
await redis_client.setex(redis_key, 60 * 60, json.dumps(call_config).encode("utf-8"))
```

**Stored Data:**
- **Call Settings**: LLM model, TTS voice, language settings
- **Tool Configuration**: Available tools and parameters  
- **Prompt Templates**: System prompts and instructions
- **TTL**: 1 hour (3,600 seconds)

#### **Level 3: Function Response Caching** (`utils/llm_functions/generic_function.py`)
```python
# Function result caching
cache_key = await get_cache_key(function_name, args)
cached_result = await cache.get(cache_key)
if not cached_result:
    # Execute function and cache result
    await cache.set(cache_key, response_json, ttl=cache_ttl)
```

**Stored Data:**
- **API Responses**: External API call results
- **Tool Outputs**: Function call responses
- **TTL**: Configurable per function (default varies)

#### **Level 4: Session Management** (`server.py:46-82`)
```python
# Redis connection pooling for session data
redis_pool = redis.ConnectionPool.from_url(REDIS_URL, decode_responses=False)
redis_client = redis.Redis.from_pool(redis_pool)
```

**Connection Features:**
- **Decode Responses**: False for binary audio data
- **Connection Pooling**: Efficient connection reuse
- **SSL Support**: Production-ready security

### Cache Performance Optimization

#### **Binary Data Handling**
- **decode_responses=False**: Efficient binary audio storage
- **Compression**: MP3 format reduces storage requirements
- **Streaming Playback**: Direct frame streaming from cache

#### **Memory Management**
- **Fallback to Memory**: `aiocache.SimpleMemoryCache` when Redis unavailable
- **TTL Management**: Automatic expiration prevents memory leaks
- **Key Hashing**: SHA256 ensures unique, consistent keys

## Vector Database Content & Structure

### Weaviate Schema & Data Model

#### **Collection Structure** (`utils/llm_functions/query_kb.py`)
```python
collection = weaviate_client.collections.get(collection_name)
response = await collection.query.near_text(
    query=question,
    limit=4,  # Top 4 chunks retrieved
    filters=Filter.by_property("knowledge_base_id").equal(kb_id)
)
```

#### **Document Properties**
- **chunk**: Text content of document segment
- **knowledge_base_id**: Multi-tenant knowledge base identifier
- **metadata**: Document metadata (title, source, etc.)

### RAG Configuration

#### **Retrieval Parameters**
- **Top-K Chunks**: 4 documents retrieved per query
- **No Reranking**: Direct semantic similarity ranking
- **No Explicit Threshold**: Uses Weaviate's default similarity scoring

#### **Multi-Tenancy Support**
```python
# Knowledge base filtering for multi-client scenarios
kb_id = kb_name_to_id_map[arguments["rag_file_name"]]
filters=Filter.by_property("knowledge_base_id").equal(kb_id)
```

#### **Query Processing** (`utils/llm_functions/query_kb.py:32-48`)
```python
if len(response.objects) == 0:
    answer = "I am sorry I couldn't find anything!"
else:
    answer_list = []
    for object_ in response.objects:
        answer_list.append(object_.properties["chunk"])
    answer = "\n".join(answer_list)  # Simple concatenation
```

### Vector Database Connection (`rag/weaviate_script.py`)

#### **Connection Configuration**
```python
weaviate_client = weaviate.WeaviateAsyncClient(
    connection_params=ConnectionParams.from_params(
        http_host=api_config.WEAVIATE_HOST,
        http_port=8080,
        http_secure=False,
        grpc_host=api_config.WEAVIATE_HOST,
        grpc_port=50051,
        grpc_secure=False,
    ),
    additional_config=AdditionalConfig(
        timeout=Timeout(init=30, query=60, insert=120)
    )
)
```

#### **Timeout Configuration**
- **Initialization**: 30 seconds
- **Query Operations**: 60 seconds  
- **Insert Operations**: 120 seconds

### Knowledge Base Management

#### **Data Storage Format**
- **Chunks**: Pre-segmented document pieces
- **Embeddings**: Vector representations of text chunks
- **Metadata**: Document source and categorization info

#### **No Advanced RAG Features**
- **No Reranking**: Simple semantic similarity ranking
- **No Hybrid Search**: Pure vector search
- **No Query Expansion**: Direct query processing
- **Simple Concatenation**: Retrieved chunks joined with newlines

The system prioritizes simplicity and speed over advanced RAG techniques, making it suitable for real-time voice interactions where low latency is critical.

## Transcript Generation Process

### Real-Time Transcript Processing (`utils/transcript.py`)

#### **TranscriptHandler Architecture**
```python
class TranscriptHandler:
    def __init__(self, logger):
        self.messages: List[TranscriptionMessage] = []  # Accumulates all messages
        
    async def on_transcript_update(self, processor: TranscriptProcessor, frame: TranscriptionUpdateFrame):
        for msg in frame.messages:
            self.messages.append(msg)  # Real-time message accumulation
```

#### **Pipeline Integration** (`bot.py:238-241`)
```python
# Transcript processors in pipeline
transcript = TranscriptProcessor()
transcript_handler = TranscriptHandler(bot_logger)

# Event handler registration
@transcript.event_handler("on_transcript_update")
async def on_transcript_update(processor, frame):
    await transcript_handler.on_transcript_update(processor, frame)
```

#### **Dual Transcript Streams** (`bot.py:607-625`)
```python
pipeline_steps = [
    # ... other processors
    transcript.user(),          # User speech transcription
    context_aggregator.user(),  # User context management
    llm,                       # LLM processing
    tts,                       # TTS generation
    # ... output
    transcript.assistant(),     # Assistant speech transcription
    context_aggregator.assistant()  # Assistant context management
]
```

### Transcript Storage & Persistence

#### **S3 Storage Process** (`utils/transcript.py:191-240`)
```python
async def store_transcript(call_id: str, transcript: list, should_upload_recording=False):
    # Filter out system messages for clean transcript
    filtered_transcript = transcript[1:] if transcript and transcript[0].get("role") == "system" else transcript
    
    # Upload to S3 with fallback to local storage
    async with session.client("s3") as s3:
        await s3.put_object(
            Bucket=BUCKET_NAME,
            Key=f"{TRANSCRIPT_FOLDER}/{call_id}.json",
            Body=json.dumps(filtered_transcript, ensure_ascii=False),
            ContentType="application/json"
        )
```

#### **Transcript Format**
```json
[
    {
        "role": "assistant",
        "content": "Hello! How can I help you today?"
    },
    {
        "role": "user", 
        "content": "I need help with my account"
    },
    {
        "role": "assistant",
        "content": "I'd be happy to help you with your account."
    }
]
```

#### **Storage Locations**
- **Primary**: AWS S3 bucket (`call-transcripts/{call_id}.json`)
- **Fallback**: Local filesystem (`/tmp/{call_id}.json`)
- **Access**: Public S3 URLs for easy retrieval

### Transcript Retrieval
```python
# Get transcript URL
def get_transcript_url(call_id: str) -> str:
    return f"https://{BUCKET_NAME}.s3.{AWS_REGION}.amazonaws.com/{TRANSCRIPT_FOLDER}/{call_id}.json"

# Retrieve transcript content
async def get_transcript_text(call_id: str):
    async with session.client("s3") as s3:
        response = await s3.get_object(Bucket=BUCKET_NAME, Key=f"{TRANSCRIPT_FOLDER}/{call_id}.json")
        return json.loads(await response["Body"].read())
```

## Local Recording Implementation

### Recording Configuration (`bot.py:184-207`)

#### **Conditional Recording Setup**
```python
# Check if local recording is enabled
record_locally = call_config.get("record", False)

if record_locally:
    audio_buffer = AudioBufferProcessor(buffer_size=0)  # Trigger only at end
    
    # Event handler for audio data
    @audio_buffer.event_handler("on_audio_data")
    async def on_audio_data(buffer, audio, sample_rate, num_channels):
        await save_audio_to_file(audio, sample_rate, num_channels, callback_call_id)
```

### Audio Capture Process (`utils/transcript.py:68-93`)

#### **Raw Audio Storage**
```python
async def save_audio_to_file(audio_data: bytes, sample_rate: int, num_channels: int, call_id: str):
    # File paths for raw audio and metadata
    raw_path = LOCAL_STORAGE_DIR / f"{call_id}.raw"      # /tmp/call-recordings/{call_id}.raw
    metadata_path = LOCAL_STORAGE_DIR / f"{call_id}.meta"  # /tmp/call-recordings/{call_id}.meta
    
    # Append audio data (continuous recording)
    async with aiofiles.open(raw_path, "ab") as f:
        await f.write(audio_data)
    
    # Store metadata once
    if not metadata_path.exists():
        metadata = {"sample_rate": sample_rate, "num_channels": num_channels}
        await aiofiles.open(metadata_path, "w").write(json.dumps(metadata))
```

#### **Audio Format Details**
- **Format**: Raw PCM (Linear 16-bit)
- **Sample Rate**: 8kHz (telephony standard)
- **Channels**: Mono (1 channel)
- **Storage**: Append mode for continuous recording

### Audio Processing & Upload (`utils/transcript.py:116-189`)

#### **PCM to MP3 Conversion**
```python
def _process_and_convert_audio(raw_path: Path, metadata_path: Path, call_id: str):
    # Read metadata and raw audio
    with open(metadata_path, "r") as f:
        metadata = json.load(f)
    with open(raw_path, "rb") as f:
        audio_data = f.read()
    
    # Convert raw PCM to WAV then MP3
    with io.BytesIO() as wav_buffer:
        with wave.open(wav_buffer, "wb") as wf:
            wf.setsampwidth(2)  # 16-bit
            wf.setnchannels(metadata["num_channels"])
            wf.setframerate(metadata["sample_rate"])
            wf.writeframes(audio_data)
        
        # Convert WAV to MP3 using pydub
        audio = AudioSegment.from_wav(wav_buffer)
        mp3_buffer = io.BytesIO()
        audio.export(mp3_buffer, format="mp3", bitrate="64k")
        return mp3_buffer.getvalue()
```

#### **S3 Upload Process**
```python
async def upload_recording_to_s3(call_id: str):
    # Wait for audio files with progressive backoff
    for attempt in range(6):
        if raw_path.exists() and metadata_path.exists():
            break
        wait_time = min(5, attempt + 1)  # 1s, 2s, 3s, 4s, 5s
        await asyncio.sleep(wait_time)
    
    # Convert to MP3 in background thread
    mp3_data = await asyncio.to_thread(_process_and_convert_audio, raw_path, metadata_path, call_id)
    
    # Upload to S3
    return await save_to_s3(mp3_data, "audio/mpeg", "mp3", RECORDING_FOLDER, call_id)
```

### Recording Pipeline Integration (`bot.py:616-620`)

#### **Pipeline Position**
```python
pipeline_steps = [
    # ... main pipeline processors
    transport.output(),         # WebSocket output to client
    audio_buffer,              # Audio recording (if enabled)
    transcript.assistant(),    # Assistant transcript
    context_aggregator.assistant()
]
```

#### **Recording Lifecycle**
1. **Start**: `audio_buffer.start_recording()` on client connection
2. **Continuous**: Audio frames captured throughout call
3. **Stop**: `audio_buffer.stop_recording()` on disconnection
4. **Process**: Convert raw PCM to MP3 after call ends
5. **Upload**: Store in S3 with public URL access

### Recording vs Provider Recording

#### **Configuration Logic**
```python
# Disable provider recording when recording locally
record_session = "false" if record_locally else "true"

# Template XML generation
formated_xml = template.format(
    record_session=record_session,  # Controls provider-side recording
    # ... other parameters
)
```

#### **Recording Options**
- **Provider Recording** (default): Telephony provider handles recording
- **Local Recording**: System captures and processes audio locally
- **Mutual Exclusion**: Only one recording method active per call

### Storage Structure
```
S3 Bucket Structure:
├── call-transcripts/
│   └── {call_id}.json     # Conversation transcripts
├── call-recordings/
│   └── {call_id}.mp3      # Audio recordings
└── Local Storage:
    ├── /tmp/call-recordings/
    │   ├── {call_id}.raw  # Raw PCM audio
    │   └── {call_id}.meta # Audio metadata
```

### Recording URLs
```python
# Get recording URL
def get_recording_url(call_id: str) -> str:
    return f"https://{BUCKET_NAME}.s3.{AWS_REGION}.amazonaws.com/{RECORDING_FOLDER}/{call_id}.mp3"
```

The recording system provides flexible audio capture with efficient processing and reliable cloud storage, supporting both real-time conversation needs and post-call analysis requirements.

---

This comprehensive system provides a full-featured AI voice agent platform capable of handling complex business communications with advanced telephony integration, multilingual support, and extensible tool calling capabilities.