#
# Copyright (c) 2024–2026, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Default P99 TTFS (Time To Final Speech) latency constants for STT services.

These values represent approximate P99 latency from speech end to final
transcript, in seconds. Override per deployment as needed.
See https://github.com/pipecat-ai/stt-benchmark
"""

# Sarvam AI STT default P99 latency (seconds)
SARVAM_TTFS_P99: float = 1.17
