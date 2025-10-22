# Twilio Chatbot

This project is a FastAPI-based chatbot that integrates with Twilio to handle WebSocket connections and provide real-time communication. The project includes endpoints for starting a call and handling WebSocket connections.

#To deploy on remote Dv machine
On the root folder. run the following commands:
1. sudo docker build  -t ringg-chatbot -f examples/ringg-chatbot/Dockerfile .
(or) sudo docker build --no-cache -t ringg-chatbot -f examples/ringg-chatbot/Dockerfile .
2. sudo docker ps -a
3. sudo docker stop <Id of the running contianer>
4. sudo docker run -p 8765:8765 -d ringg-chatbot.

## Table of Contents

- [Twilio Chatbot](#twilio-chatbot)
  - [Table of Contents](#table-of-contents)
  - [Features](#features)
  - [Requirements](#requirements)
  - [Installation](#installation)
  - [Configure Twilio URLs](#configure-twilio-urls)
  - [Running the Application](#running-the-application)
    - [Using Python](#using-python)
    - [Using Docker](#using-docker)
  - [Usage](#usage)
- [Make sure ENVIRONMENT=development in your .env](#make-sure-environmentdevelopment-in-your-env)
- [Visit: http://localhost:8765/client/](#visit-httplocalhost8765client)
  - [End-of-Call Notice (pre-hangup announcement)](#end-of-call-notice-pre-hangup-announcement)

## Features

- **FastAPI**: A modern, fast (high-performance), web framework for building APIs with Python 3.6+.
- **WebSocket Support**: Real-time communication using WebSockets.
- **CORS Middleware**: Allowing cross-origin requests for testing.
- **Dockerized**: Easily deployable using Docker.

## Requirements

- Python 3.10
- Docker (for containerized deployment)
- ngrok (for tunneling)
- Twilio Account

## Installation

1. **Set up a virtual environment** (optional but recommended):
    ```sh
    python -m venv venv
    source venv/bin/activate  # On Windows, use `venv\Scripts\activate`
    ```

2. **Install dependencies**:
    ```sh
    pip install -r requirements.txt
    ```

3. **Create .env**:
    create .env based on env.example

4. **Install ngrok**:
    Follow the instructions on the [ngrok website](https://ngrok.com/download) to download and install ngrok.

## Configure Twilio URLs

1. **Start ngrok**:
    In a new terminal, start ngrok to tunnel the local server:
    ```sh
    ngrok http 8765
    ```

2. **Update the Twilio Webhook**:
    Copy the ngrok URL and update your Twilio phone number webhook URL to `http://<ngrok_url>/start_call`.

3. **Update streams.xml**:
    Copy the ngrok URL and update templates/streams.xml with `wss://<ngrok_url>/ws`.

## Running the Application

### Using Python

1. **Run the FastAPI application**:
    ```sh
    python server.py
    ```

### Using Docker

1. **Build the Docker image**:
    ```sh
    docker build -t twilio-chatbot .
    ```

2. **Run the Docker container**:
    ```sh
    docker run -it --rm -p 8765:8765 twilio-chatbot
    ```
## Usage

To start a call, simply make a call to your Twilio phone number. The webhook URL will direct the call to your FastAPI application, which will handle it accordingly.



1. ngrok http 8765
2. Put the ngrok url in the .env file https://8bde-4-186-62-155.ngrok-free.app
3. pip install -r dev-requirements.txt
4. pip install -r examples/ringg-chatbot/requirements.txt
5. To use local: pip install --editable ".[daily,cartesia,openai,silero,deepgram,azure,elevenlabs,google,soundfile]" -> This should be run in the root dir
6. cd examples/ringg-chatbot
7. python server.py
Note: Setup a prehook for formatting the code. This needs to be done once when you setup the repo.
pip install pre-commit && pre-commit install

#To convert mp3 to pcm for fillers[Not required anymore]:
ffmpeg -i examples/ringg-chatbot/fillers/en-IN-RehaanNeural/en_got_it.mp3 -acodec pcm_s16le -ar 8000 -ac 1 -f s16le examples/ringg-chatbot/fillers/en-IN-RehaanNeural/en_got_it.pcm

#For filler words to be powered from local, create a directory with the voice name(voice key in the call_config) and then copy the mp3 files to that directory with the filler phrase name as the filename. Replace spaces with _ in the file name.


To deploy new verison fo pipecat, use 
rm -rf dist/
python -m build
twine upload dist/*
But before that make sure you have access to the pypi dv account.
Update:(22-Oct-2025):
1. If you merge to dv-stage, if there are any changes in src/pipecat, a new version is released automatically.
2. If you merge directly to dv-main, auto release won't work. There's a github action called "force_push_to_pypi" that will release the version. Type the branch name as dv-main in the box.



  To test locally on your browser:
  # Make sure ENVIRONMENT=development in your .env
  python server.py
  # Visit: http://localhost:8765/client/
  To test a different call config, change the config dictionary inside  the /api/offer endpoint
  @router.post("/api/offer")

## End-of-Call Notice (pre-hangup announcement)

Add a short announcement before the telephony provider cuts the call at `max_call_length`.

- `timeout_msg_on` (bool): Enable/disable the feature. Default: `false`.
- `timeout_texts` (map): Language → message. Keys can be base 2‑letter (e.g., "en", "hi") or locale codes (e.g., "en-IN", "hi-IN"). Example: `{ "en-IN": "Call ending.", "hi-IN": "कॉल समाप्त हो रही है." }`
- `timeout_msg_dur` (int): Seconds before `max_call_length` to speak the message. Default: `10`.

Behavior:
- Language is inferred from the most recent LLM assistant output (script/diacritics heuristic). Keys in `timeout_texts` are normalized to their base 2‑letter codes when matching (e.g., "en-IN" → "en").
- Allowed languages are derived from `call_config.language` and `call_config.add_langs` (normalized to base 2‑letter codes). If the detected language is not allowed, the notice falls back to "en" if present, otherwise the first available entry.
- The pipeline sends a StartInterruption frame to cut ongoing bot speech, then mutes STT while delivering the final message so user speech doesn’t interfere.

Example `call_config`:
```
{
  "max_call_length": 300,
  "language": "en-IN",
  "add_langs": ["hi-IN"],
  "timeout_msg_on": true,
  "timeout_texts": {
    "en-IN": "We’re wrapping up this call.",
    "hi-IN": "यह कॉल समाप्त हो रही है."
  },
  "timeout_msg_dur": 12
}
```
