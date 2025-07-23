# ConVox WebSocket Integration

This document describes the ConVox telephony integration for the ringg-chatbot system.

## Overview

ConVox integration enables real-time voice communication through ConVox's WebSocket-based telephony platform. The integration follows the same patterns as existing telephony providers (Plivo, Twilio, Exotel) and provides:

- Outbound call initiation
- Real-time audio streaming via WebSocket
- DTMF (keypad) input handling
- Call status callbacks and monitoring
- Audio format conversion (PCM, 8kHz)

## Architecture

### Components

1. **ConVoxFrameSerializer** (`src/pipecat/serializers/convox.py`)
   - Handles WebSocket message serialization/deserialization
   - Converts between Pipecat frames and ConVox protocol
   - Manages audio format conversion

2. **ConVox API Endpoints** (`examples/ringg-chatbot/server.py`)
   - `/convox/call` - Initiate outbound calls
   - `/convox/ws` - WebSocket endpoint for audio streaming
   - `/convox/callback` - Call status callbacks
   - `/convox/status` - Status update forwarding

3. **ConVox Utilities** (`examples/ringg-chatbot/utils/convox_utils.py`)
   - API authentication helpers
   - Phone number formatting
   - Signature verification
   - WebSocket message handling

## Configuration

### Environment Variables

```bash
# ConVox API Configuration
CONVOX_API_URL=https://api.convox.com/v1/calls
CONVOX_API_KEY=your_convox_api_key_here
CONVOX_API_SECRET=your_convox_api_secret_here
```

### Call Configuration

```json
{
  "telephony_provider": "convox",
  "llm_model": "gpt-4o-mini",
  "tts_provider": "azure",
  "stt_provider": "deepgram",
  "voice": "en-US-SaraNeural",
  "language": "en-US",
  "intro_message": "Hello, this is your AI assistant.",
  "max_call_length": 300
}
```

## Usage

### Initiating a Call

```bash
curl -X POST "https://your-domain.com/pc/v1/convox/call" \
  -H "Content-Type: application/json" \
  -H "X-API-KEY: your_api_key" \
  -d '{
    "call_id": "unique_call_id",
    "from": "your_convox_number",
    "recipient_phone_number": "+1234567890",
    "call_config": {
      "telephony_provider": "convox",
      "intro_message": "Hello from ConVox!",
      "max_call_length": 300
    }
  }'
```

### WebSocket Flow

1. **Connection**: ConVox establishes WebSocket connection to `/convox/ws`
2. **Start Event**: ConVox sends initial `start` event with call/stream IDs
3. **Audio Streaming**: Bidirectional audio data exchange
4. **DTMF Events**: Keypad inputs transmitted as DTMF events
5. **Termination**: Call end triggers cleanup and callbacks

### Message Format

#### ConVox → Pipecat

```json
{
  "event": "media",
  "stream_id": "stream_123",
  "call_id": "call_456",
  "media": {
    "payload": "base64_encoded_audio_data",
    "content_type": "audio/pcm",
    "sample_rate": 8000,
    "channels": 1
  }
}
```

#### Pipecat → ConVox

```json
{
  "event": "media",
  "stream_id": "stream_123",
  "call_id": "call_456",
  "media": {
    "payload": "base64_encoded_audio_data",
    "content_type": "audio/pcm",
    "sample_rate": 8000,
    "channels": 1
  }
}
```

## Audio Processing

### Format Specifications

- **Sample Rate**: 8kHz (standard telephony)
- **Format**: PCM (Pulse Code Modulation)
- **Channels**: 1 (mono)
- **Encoding**: Base64 for WebSocket transmission

### Resampling

The integration automatically handles resampling between:
- Pipecat pipeline sample rate (configurable)
- ConVox required sample rate (8kHz)

## Error Handling

### Common Errors

1. **Authentication Failures**
   - Check `CONVOX_API_KEY` and `CONVOX_API_SECRET`
   - Verify API endpoint URL

2. **WebSocket Connection Issues**
   - Check network connectivity
   - Verify WebSocket URL format
   - Monitor connection timeouts

3. **Audio Format Errors**
   - Ensure proper PCM format
   - Check base64 encoding/decoding
   - Verify sample rate compatibility

### Debugging

Enable debug logging:

```python
import logging
logging.getLogger("pipecat.serializers.convox").setLevel(logging.DEBUG)
```

## Testing

### Unit Tests

Run ConVox serializer tests:

```bash
pytest tests/test_convox_serializer.py -v
```

### Integration Tests

Test with ConVox sandbox:

```bash
# Set sandbox environment
export CONVOX_API_URL=https://sandbox-api.convox.com/v1/calls
export CONVOX_API_KEY=sandbox_key

# Run integration tests
python examples/ringg-chatbot/test_convox_integration.py
```

## Monitoring

### Metrics

- Call initiation success rate
- WebSocket connection stability
- Audio quality metrics
- DTMF recognition accuracy

### Logging

Key log events:
- Call initiation requests
- WebSocket connection events
- Audio frame processing
- Error conditions

## Security

### Authentication

- API key-based authentication
- Optional webhook signature verification
- Secure WebSocket connections (WSS)

### Data Protection

- Audio data is processed in real-time
- No persistent storage of audio content
- Secure transmission over HTTPS/WSS

## Limitations

1. **Audio Format**: Currently supports PCM only
2. **Sample Rate**: Fixed at 8kHz for telephony compatibility
3. **Channels**: Mono audio only
4. **Codec**: No compression/decompression support

## Future Enhancements

1. **Multiple Audio Formats**: Support for additional codecs
2. **Video Support**: WebRTC integration for video calls
3. **Advanced DTMF**: Custom DTMF tone generation
4. **Call Recording**: Built-in recording capabilities
5. **Analytics**: Enhanced call quality metrics

## Support

For technical support:
- Check ConVox API documentation
- Review Pipecat framework documentation
- Monitor application logs for error details
- Contact ConVox support for API-specific issues

## Changelog

### v1.0.0
- Initial ConVox integration
- WebSocket audio streaming
- DTMF input support
- Call management endpoints
- Authentication and security





# ConVox WebSocket Protocol Documentation

## Connection Flow

### 1. WebSocket Connection
```
URL: wss://your-server.com/convox/ws?callback_call_id=<call_id>
Protocol: WebSocket
```

### 2. Connection Establishment Sequence

#### Step 1: Connection Established Event (ConVox → Server)
```json
{
    "event": "Connection Established",
    "callid": "unknown_c6e263bd-ef89-4697-b3c4-a78200683dfb",
    "caller": "unknown",
    "event_timestamp": "2025-07-23T14:19:36.863981"
} 
```

#### Step 2: Start Event (ConVox → Server)
```json
{
    "sequenceNumber": 0,
    "event": "start",
    "start": {
        "callId": "74e750c3-24e9-4f07-873a-10617a4ba692",
        "streamId": "c6e263bd-ef89-4697-b3c4-a78200683dfb",
        "accountId": "freeswitch_bridge",
        "caller": "+918882876897",
        "tracks": ["inbound"],
        "mediaFormat": {
            "encoding": "audio/x-l16",
            "sampleRate": 16000
        }
    },
    "extra_headers": "{}"
}
```

#### Step 3: Bridge Connected Event (ConVox → Server)
```json
{
    "event_type": "bridge_connected",
    "client_id": "client2",
    "message": "FreeSWITCH Bridge connected to event receiver for client client2",
    "timestamp": "2025-07-23T14:19:38.077661"
}
```

## Audio Events

### Incoming Audio (ConVox → Server)
```json
{
    "sequenceNumber": 76,
    "streamId": "c6e263bd-ef89-4697-b3c4-a78200683dfb",
    "event": "media",
    "media": {
        "track": "inbound",
        "timestamp": "1753260578117",
        "chunk": 76,
        "payload": "DgAOAAoABAD9//r/+//9//3/+//7//3//v/5//L/8f/2//v/+f/2//f//P8BAAEAAAD//wAAAAAAAAAAAAAAAAAAAAAAAP//AAADAAgACgAIAAQAAAD//wAAAQAAAP//AAAEAAcACQAJAAgABwAIAAkACQAHAAQAAQD/////AAABAAEA..."
    },
    "extra_headers": "{}",
    "client_id": "client2"
}
```

### Outgoing Audio (Server → ConVox)
```json
{
    "event": "play_audio",
    "details": {
        "timestamp": "2025-07-23T14:19:40.123456",
        "direction": "WSS",
        "message": "Audio sent to ConVox"
    },
    "data": {
        "audioContentType": "wav",
        "audioContent": "UklGRjQEAABXQVZFZm10IBAAAAABAAIAEBIAAQAAEBIABAI..." 
    }
}
```

## Audio Format Specifications

### Input Audio (from ConVox)
- **Encoding**: `audio/x-l16` (Linear PCM)
- **Sample Rate**: 16000 Hz
- **Channels**: 1 (Mono)
- **Bit Depth**: 16-bit
- **Endianness**: Little-endian
- **Format**: Base64 encoded raw PCM data

### Output Audio (to ConVox)
- **Content Type**: `wav`
- **Sample Rate**: 16000 Hz
- **Channels**: 1 (Mono)
- **Bit Depth**: 16-bit
- **Format**: Base64 encoded WAV data

## Test Scenarios for Postman

### Scenario 1: Connection Test
1. **Connect WebSocket**: `wss://your-server.com/convox/ws?callback_call_id=test123`
2. **Send Connection Established**:
```json
{
    "event": "Connection Established",
    "callid": "test_stream123",
    "caller": "+1234567890",
    "event_timestamp": "2025-07-23T14:19:36.863981"
}
```
3. **Send Start Event**:
```json
{
    "sequenceNumber": 0,
    "event": "start",
    "start": {
        "callId": "test123",
        "streamId": "stream123",
        "accountId": "test_account",
        "caller": "+1234567890",
        "tracks": ["inbound"],
        "mediaFormat": {
            "encoding": "audio/x-l16",
            "sampleRate": 16000
        }
    },
    "extra_headers": "{}"
}
```

### Scenario 2: Audio Input Test
Send media events with short audio clips:
```json
{
    "sequenceNumber": 1,
    "streamId": "stream123",
    "event": "media",
    "media": {
        "track": "inbound",
        "timestamp": "1753260578117",
        "chunk": 1,
        "payload": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=="
    },
    "extra_headers": "{}",
    "client_id": "test_client"
}
```

### Scenario 3: Expected Bot Response
After sending the above events, you should receive:
```json
{
    "event": "play_audio",
    "details": {
        "timestamp": "2025-07-23T14:19:40.123456",
        "direction": "WSS",
        "message": "Audio sent to ConVox"
    },
    "data": {
        "audioContentType": "wav",
        "audioContent": "<base64_encoded_wav_data>"
    }
}
```

## Debugging Tips

### 1. Check Bot Initialization
Look for these log patterns:
```
🔗 BOT CONNECTION: New client connected
🎤 BOT INTRO: Playing intro message: 'Hello! This is your ringg assistant...'
🎤 BOT INTRO: Intro message TTS processing completed
```

### 2. Check Audio Processing
Look for these log patterns:
```
🎵 CONVOX DESERIALIZE: Received audio from ConVox - X bytes at 16000Hz
🎵 CONVOX SERIALIZE: Processing AudioRawFrame - Original: X bytes at 16000Hz
🎵 CONVOX SERIALIZE: Sending play_audio event to ConVox
```

### 3. Check Pipeline Flow
```
🎙️ STT OUTPUT: User said: 'hello'
🧠 LLM OUTPUT → 🔊 TTS INPUT: Assistant response: 'Hi there!'
🔊 TTS INIT: Initialized elevenlabs TTS with voice...
```

## Common Issues

### Issue 1: No Audio Output
- **Symptom**: No `🎵 CONVOX SERIALIZE` logs
- **Cause**: Bot not generating audio responses
- **Solution**: Check TTS service initialization and intro message processing

### Issue 2: Sample Rate Mismatch
- **Symptom**: Distorted or silent audio
- **Cause**: Sample rate mismatch between ConVox (16kHz) and pipeline
- **Solution**: Ensure all components use 16kHz sample rate

### Issue 3: Base64 Encoding Issues
- **Symptom**: Audio decoding errors
- **Cause**: Malformed base64 payload
- **Solution**: Validate base64 encoding of audio data

## Postman Collection Setup

### Headers
```
Upgrade: websocket
Connection: Upgrade
Sec-WebSocket-Key: <generated>
Sec-WebSocket-Version: 13
```

### Test Messages
Use the JSON payloads above in sequence:
1. Connection Established
2. Start Event  
3. Media Events (with real or dummy audio data)
4. Expect play_audio responses from server

### Audio Data Generation
For testing, you can use:
- **Silent Audio**: String of zeros encoded as base64
- **Tone Audio**: Simple sine wave PCM data
- **Real Audio**: Actual recorded speech converted to 16kHz PCM

## Sample Audio Payloads

### 1 Second of Silence (16kHz, Mono, 16-bit)
```
Base64: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==
```

### Test Tone (440Hz for 0.1 seconds)
```
Base64: (Generate using audio tools and convert to base64)
```