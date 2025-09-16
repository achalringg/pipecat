FROM python:3.12-bookworm

# Update system packages and install security updates first
RUN apt-get update && apt-get upgrade -y

# Install system dependencies including git-lfs for model download and build tools for pyrnnoise
RUN apt-get install -y \
    git \
    git-lfs \
    ffmpeg \
    cmake \
    build-essential \
    wget \
    curl \
    ca-certificates \
    && git lfs install \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# copy in your built wheel(s)
COPY dist/ /app/dist/

# install the newest wheel with extras including Smart Turn V2 support
RUN set -eux; \
    # pick the newest .whl in /app/dist
    WHEEL=$(ls -1t /app/dist/*.whl | head -1); \
    echo "Installing wheel: $WHEEL"; \
    pip install --no-cache-dir \
    "${WHEEL}[daily,cartesia,openai,silero,deepgram,azure,elevenlabs,noisereduce,gladia,google,groq,sentry,soundfile,local-smart-turn,speechmatics,remote-smart-turn]"

# Download Smart Turn V2 model at build time for zero cold-start
# This ensures the model is baked into the image
# RUN mkdir -p /models && \
#     git clone https://huggingface.co/pipecat-ai/smart-turn-v2 /models/smart-turn-v2 && \
#     rm -rf /models/smart-turn-v2/.git && \
#     echo "Smart Turn V2 model downloaded successfully"

# install example requirements
COPY examples/ringg-chatbot/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Install CPU-only PyTorch first to prevent CUDA version installation
RUN pip install torch torchvision torchaudio --index-url https://download.pytorch.org/whl/cpu

# Build and install pyrnnoise from source with improved error handling
RUN pip install numpy cython && \
    cd /tmp && \
    git clone --recursive https://github.com/pengzhendong/pyrnnoise.git pyrnnoise && \
    cd pyrnnoise && \
    git submodule update --init --recursive && \
    cmake -B pyrnnoise/build -DCMAKE_BUILD_TYPE=Release && \
    cmake --build pyrnnoise/build --target install && \
    pip install . && \
    cd / && rm -rf /tmp/pyrnnoise

# copy your app
COPY examples/ringg-chatbot/ /app/

# Set environment variables for production
# ENV LOCAL_SMART_TURN_MODEL_PATH=/models/smart-turn-v2 \
#     HF_HOME=/models/.hf-cache \
#     # OMP_NUM_THREADS=1 \
#     # MKL_NUM_THREADS=1 \
#     # TORCH_NUM_THREADS=1 \
#     # TORCH_NUM_INTEROP_THREADS=1 \
#     ANALYZER_POOL_SIZE=1 \
#     ENABLE_SMART_TURN=true

EXPOSE 8765
CMD ["python", "-u", "server.py"]