#
# Copyright (c) 2024-2025 Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Tests for custom user aggregator business logic.

These tests validate production-critical behaviors for telephony use cases:
  1. Smart aggregation push — late transcriptions pushed immediately
  2. Transcript drop — rejected words removed from conversation transcript
  3. LLM processing signal — VAD tightened before LLM starts
  4. Duplicate transcript prevention — same STT text doesn't trigger double LLM
  5. Force-interrupt on late speech — trigger_interruption param
  6. Stale aggregation cleanup — old text cleared on new speech

Each test class documents the INTUITION behind the feature and tests the
BEHAVIOR generically. To test a new aggregator implementation, add it to
the parametrized fixtures.

Run: pytest tests/test_user_aggregator_customizations.py -v
"""

import asyncio
import inspect
import time
import unittest
from abc import ABC, abstractmethod
from typing import Any, List, Optional, Tuple
from unittest.mock import AsyncMock

from pipecat.frames.frames import (
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    EndFrame,
    Frame,
    InterimTranscriptionFrame,
    InterruptionFrame,
    LLMContextFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMProcessingInitiatedFrame,
    LLMTextFrame,
    StartFrame,
    TranscriptionFrame,
    TranscriptDropFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response import (
    LLMUserAggregatorParams,
    LLMUserContextAggregator,
)
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregator,
)
from pipecat.processors.aggregators.openai_llm_context import (
    OpenAILLMContext,
    OpenAILLMContextFrame,
)
from pipecat.processors.frame_processor import FrameDirection


# ---------------------------------------------------------------------------
# Test Harness: Generic aggregator wrapper
# ---------------------------------------------------------------------------

class AggregatorUnderTest:
    """Wraps any user aggregator to capture pushed frames for assertion."""

    def __init__(self, aggregator):
        self.aggregator = aggregator
        self.pushed_frames: List[Tuple[Frame, FrameDirection]] = []
        self._original_push = aggregator.push_frame

        async def capturing_push(frame, direction=FrameDirection.DOWNSTREAM):
            self.pushed_frames.append((frame, direction))
            # Don't call original — avoids needing a full pipeline
        aggregator.push_frame = capturing_push

        # Also capture push_interruption_task_frame_and_wait
        self.interruption_pushed = False

        async def capturing_interrupt():
            self.interruption_pushed = True
        if hasattr(aggregator, "push_interruption_task_frame_and_wait"):
            aggregator.push_interruption_task_frame_and_wait = capturing_interrupt

    @property
    def downstream_frames(self) -> List[Frame]:
        return [f for f, d in self.pushed_frames if d == FrameDirection.DOWNSTREAM]

    @property
    def upstream_frames(self) -> List[Frame]:
        return [f for f, d in self.pushed_frames if d == FrameDirection.UPSTREAM]

    @property
    def downstream_frame_types(self) -> List[type]:
        return [type(f) for f in self.downstream_frames]

    @property
    def upstream_frame_types(self) -> List[type]:
        return [type(f) for f in self.upstream_frames]

    def clear(self):
        self.pushed_frames.clear()
        self.interruption_pushed = False


def make_transcription(text: str, frame_id: int = 1, metadata: dict = None) -> TranscriptionFrame:
    """Create a TranscriptionFrame with given text and optional metadata."""
    frame = TranscriptionFrame(text=text, user_id="user1", timestamp="2025-01-01T00:00:00Z")
    frame._id = frame_id
    if metadata:
        frame._metadata = metadata
    return frame


def create_old_aggregator() -> Tuple[Any, AggregatorUnderTest]:
    """Create the Chat Completions path aggregator (LLMUserContextAggregator)."""
    context = OpenAILLMContext()
    agg = LLMUserContextAggregator(context)
    return context, AggregatorUnderTest(agg)


def create_universal_aggregator() -> Tuple[Any, AggregatorUnderTest]:
    """Create the Responses API path aggregator (LLMUserAggregator)."""
    context = LLMContext()
    pair = LLMContextAggregatorPair(context)
    return context, AggregatorUnderTest(pair.user())


# ============================================================================
# CUSTOMIZATION 1: Smart Aggregation Push on Late Transcriptions
# ============================================================================
# INTUITION:
# In telephony, STT services deliver final transcriptions 200-800ms AFTER the
# user stops speaking. The standard behavior (wait for aggregation timeout) adds
# an unnecessary 0.5s delay. Our custom logic detects this scenario and pushes
# the aggregation IMMEDIATELY when:
#   - User stopped speaking <1s ago + new (non-duplicate) text arrives
#   - User stopped speaking <3s ago + bot is silent + new text
#   - Frame metadata explicitly requests push (push_aggregation=True)
#
# This saves 200-500ms on TTFB — critical for natural conversation flow.
# ============================================================================

class TestSmartAggregationPush(unittest.IsolatedAsyncioTestCase):
    """Verify that late transcriptions are pushed immediately, not after timeout."""

    async def _test_late_transcription_immediate_push(self, context, harness):
        """After user stops speaking, a transcription arriving within 1s should
        trigger immediate aggregation push (not wait for timeout)."""
        agg = harness.aggregator

        # Simulate: user spoke then stopped
        agg._user_speaking = False
        if hasattr(agg, "_last_user_speaking_time"):
            agg._last_user_speaking_time = time.time() - 0.3  # 300ms ago
        if hasattr(agg, "_latest_final_transcript"):
            agg._latest_final_transcript = ""
        if hasattr(agg, "_last_aggregation_push_time"):
            agg._last_aggregation_push_time = 0
        agg._bot_speaking = False
        agg._aggregation = ""

        # Handle a late transcription
        await agg._handle_transcription(make_transcription("hello world"))

        # Check: was aggregation pushed (cleared)?
        return agg._aggregation == ""

    async def test_old_aggregator_pushes_immediately(self):
        """Chat Completions aggregator pushes late transcription immediately."""
        ctx, harness = create_old_aggregator()
        pushed = await self._test_late_transcription_immediate_push(ctx, harness)
        assert pushed, (
            "Old aggregator should push aggregation immediately on late transcription"
        )

    async def test_universal_aggregator_behavior(self):
        """Universal aggregator behavior on late transcription.
        Currently it does NOT push immediately — it waits for timeout."""
        ctx, harness = create_universal_aggregator()
        pushed = await self._test_late_transcription_immediate_push(ctx, harness)
        # This documents the current gap. When ported, flip assertion to True.
        assert not pushed, (
            "Universal aggregator does not push immediately (known gap). "
            "When this fails, the gap has been fixed — update this test."
        )

    async def _test_single_word_not_interrupted(self, context, harness):
        """Single-word utterances ('ok', 'hmm') should NOT interrupt the bot."""
        agg = harness.aggregator

        agg._user_speaking = False
        if hasattr(agg, "_last_user_speaking_time"):
            agg._last_user_speaking_time = time.time() - 0.3
        if hasattr(agg, "_latest_final_transcript"):
            agg._latest_final_transcript = ""
        if hasattr(agg, "_last_aggregation_push_time"):
            agg._last_aggregation_push_time = time.time() - 0.3
        agg._bot_speaking = False
        agg._aggregation = ""

        push_called = False
        original = agg.push_aggregation

        async def tracking_push(*args, **kwargs):
            nonlocal push_called
            push_called = True

        agg.push_aggregation = tracking_push
        await agg._handle_transcription(make_transcription("ok"))
        return push_called

    async def test_old_aggregator_blocks_single_word_interrupt(self):
        """Old aggregator does NOT push single-word interrupt (filters noise)."""
        ctx, harness = create_old_aggregator()
        pushed = await self._test_single_word_not_interrupted(ctx, harness)
        assert not pushed, (
            "Old aggregator should NOT push single-word transcription as interrupt"
        )


# ============================================================================
# CUSTOMIZATION 2: TranscriptDropFrame on Rejected Interruptions
# ============================================================================
# INTUITION:
# When interruption strategies REJECT user speech (e.g., "uh huh" during bot
# response isn't meaningful enough to interrupt), the aggregation is discarded.
# But the STT transcript already emitted those words downstream.
#
# TranscriptDropFrame is sent UPSTREAM to tell TranscriptProcessor: "remove
# these words from the conversation transcript." Without this, the user sees
# words in the transcript that the bot never responded to.
#
# Real example: Bot is explaining something. User says "hmm ok". Strategy
# says: don't interrupt. Old path: "hmm ok" vanishes from transcript.
# Universal path: "hmm ok" stays in transcript forever.
# ============================================================================

class TestTranscriptDrop(unittest.IsolatedAsyncioTestCase):
    """Verify rejected transcriptions are dropped from conversation transcript."""

    async def _test_rejected_interruption_drops_transcript(self, context, harness):
        """When interruption is rejected, pending transcription IDs should be
        sent upstream as TranscriptDropFrame."""
        agg = harness.aggregator

        # Setup: aggregator has pending text and IDs
        agg._aggregation = "uh huh"
        agg._bot_speaking = True
        if hasattr(agg, "_pending_transcription_ids"):
            agg._pending_transcription_ids = [10, 11]

        # Mock interruption strategy that says "don't interrupt"
        mock_strategy = AsyncMock()
        mock_strategy.append_text = AsyncMock()
        mock_strategy.should_interrupt = AsyncMock(return_value=False)
        agg._interruption_strategies = [mock_strategy]

        harness.clear()
        await agg.push_aggregation()

        # Check: was TranscriptDropFrame pushed upstream?
        drop_frames = [f for f in harness.upstream_frames if isinstance(f, TranscriptDropFrame)]
        return len(drop_frames) > 0

    async def test_old_aggregator_drops_transcript(self):
        """Old aggregator sends TranscriptDropFrame on rejected interruption."""
        ctx, harness = create_old_aggregator()
        dropped = await self._test_rejected_interruption_drops_transcript(ctx, harness)
        assert dropped, (
            "Old aggregator must send TranscriptDropFrame when interruption is rejected"
        )

    async def test_universal_aggregator_behavior(self):
        """Universal aggregator behavior on rejected interruption.
        Currently it does NOT send TranscriptDropFrame."""
        ctx, harness = create_universal_aggregator()
        dropped = await self._test_rejected_interruption_drops_transcript(ctx, harness)
        # Document the gap. When ported, flip to assert dropped.
        assert not dropped, (
            "Universal aggregator does not drop transcripts (known gap). "
            "When this fails, the gap has been fixed — update this test."
        )


# ============================================================================
# CUSTOMIZATION 3: LLMProcessingInitiatedFrame Before Context Push
# ============================================================================
# INTUITION:
# BotSpeakingFrameMonitor listens for LLMProcessingInitiatedFrame to tighten
# VAD sensitivity. When LLM is about to process, we want FASTER interruption
# detection because the bot will start speaking soon.
#
# Sequence: User finishes → [LLMProcessingInitiatedFrame] → [LLMContextFrame]
# The first frame tightens VAD. The second triggers the LLM.
#
# Without this, VAD stays in relaxed mode during LLM processing. User
# interruptions during the LLM → TTS → audio phase are detected ~200ms
# slower. In telephony, 200ms is the difference between natural and awkward.
# ============================================================================

class TestLLMProcessingInitiatedSignal(unittest.IsolatedAsyncioTestCase):
    """Verify that a signal frame precedes the context frame to tighten VAD."""

    async def _test_signal_before_context(self, context, harness):
        """_process_aggregation should push LLMProcessingInitiatedFrame
        before the context frame."""
        agg = harness.aggregator
        agg._aggregation = "what is the weather"

        harness.clear()
        await agg._process_aggregation()

        types = harness.downstream_frame_types
        has_signal = LLMProcessingInitiatedFrame in types
        return has_signal, types

    async def test_old_aggregator_emits_signal(self):
        """Old aggregator pushes LLMProcessingInitiatedFrame before context."""
        ctx, harness = create_old_aggregator()
        has_signal, types = await self._test_signal_before_context(ctx, harness)
        assert has_signal, (
            f"Old aggregator must emit LLMProcessingInitiatedFrame. Got: {types}"
        )
        # Verify ordering
        signal_idx = types.index(LLMProcessingInitiatedFrame)
        context_idx = types.index(OpenAILLMContextFrame)
        assert signal_idx < context_idx, (
            "Signal must come BEFORE context frame"
        )

    async def test_universal_aggregator_behavior(self):
        """Universal aggregator behavior for processing signal.
        Currently does NOT emit LLMProcessingInitiatedFrame."""
        ctx, harness = create_universal_aggregator()
        has_signal, types = await self._test_signal_before_context(ctx, harness)
        assert not has_signal, (
            "Universal aggregator does not emit LLMProcessingInitiatedFrame (known gap). "
            f"Got: {types}. When this fails, the gap has been fixed."
        )


# ============================================================================
# CUSTOMIZATION 4: Duplicate Transcript Prevention
# ============================================================================
# INTUITION:
# STT services (especially Deepgram) occasionally deliver the same final
# transcription text multiple times when audio boundaries are ambiguous.
# Each delivery would normally trigger a separate LLM call.
#
# For telephony bots, double-responding is extremely confusing:
#   User: "Transfer me to support"
#   Bot: "Sure, transferring you now." (first LLM call)
#   Bot: "Sure, transferring you now." (duplicate LLM call!)
#
# Tracking _latest_final_transcript and comparing prevents the duplicate push.
# ============================================================================

class TestDuplicateTranscriptPrevention(unittest.IsolatedAsyncioTestCase):
    """Verify same transcription text doesn't trigger aggregation twice."""

    async def _test_duplicate_not_pushed_twice(self, context, harness):
        """Sending the same transcription text twice should not push twice."""
        agg = harness.aggregator

        agg._user_speaking = False
        agg._bot_speaking = False
        if hasattr(agg, "_last_user_speaking_time"):
            agg._last_user_speaking_time = time.time() - 0.3
        if hasattr(agg, "_latest_final_transcript"):
            agg._latest_final_transcript = ""
        if hasattr(agg, "_last_aggregation_push_time"):
            agg._last_aggregation_push_time = 0
        agg._aggregation = ""

        push_count = 0
        async def counting_push(*args, **kwargs):
            nonlocal push_count
            push_count += 1
        agg.push_aggregation = counting_push

        # First transcription
        await agg._handle_transcription(make_transcription("transfer me"))
        count_after_first = push_count

        # Simulate aggregation was processed (cleared)
        agg._aggregation = ""

        # Same text again
        await agg._handle_transcription(make_transcription("transfer me"))
        count_after_second = push_count

        return count_after_first, count_after_second

    async def test_old_aggregator_deduplicates(self):
        """Old aggregator blocks duplicate transcription from pushing twice."""
        ctx, harness = create_old_aggregator()
        first, second = await self._test_duplicate_not_pushed_twice(ctx, harness)
        assert first > 0, "First transcription should push"
        assert second == first, (
            f"Duplicate should NOT push again. First: {first}, After dup: {second}"
        )

    async def test_universal_aggregator_behavior(self):
        """Universal aggregator behavior with duplicates.
        Currently it has no dedup — both transcriptions are processed."""
        ctx, harness = create_universal_aggregator()
        # Universal just appends to aggregation and sets event — no push logic
        # in _handle_transcription, so push_count stays 0 for both.
        # The real issue manifests when timeout fires twice.
        agg = harness.aggregator

        agg._user_speaking = False
        agg._aggregation = ""

        await agg._handle_transcription(make_transcription("transfer me"))
        first_agg = agg._aggregation

        await agg._handle_transcription(make_transcription("transfer me"))
        second_agg = agg._aggregation

        # Universal appends both — "transfer me transfer me"
        assert "transfer me transfer me" in second_agg, (
            "Universal aggregator appends duplicate text (known gap). "
            f"Got: '{second_agg}'. When dedup is added, this will change."
        )


# ============================================================================
# CUSTOMIZATION 5: Force-Interrupt via push_aggregation Parameter
# ============================================================================
# INTUITION:
# The smart push logic (Customization 1) detects when a late transcription
# should interrupt the bot. It calls push_aggregation(trigger_interruption=True).
# Without interruption strategies, this pushes an InterruptionFrame to stop
# the bot's TTS output before submitting the new user message.
#
# Without this parameter, there's no way for the transcription handler to
# signal "this is important enough to interrupt."
# ============================================================================

class TestForceInterruptParameter(unittest.IsolatedAsyncioTestCase):
    """Verify push_aggregation can force an interruption."""

    async def _test_trigger_interruption_pushes_interrupt_frame(self, context, harness):
        """Calling push_aggregation(trigger_interruption=True) should push
        InterruptionFrame downstream before the context frame."""
        agg = harness.aggregator
        agg._aggregation = "stop please"
        agg._bot_speaking = False  # No strategies needed
        agg._interruption_strategies = []

        harness.clear()

        sig = inspect.signature(agg.push_aggregation)
        if "trigger_interruption" in sig.parameters:
            await agg.push_aggregation(trigger_interruption=True)
            types = harness.downstream_frame_types
            has_interruption = InterruptionFrame in types
            return True, has_interruption, types
        else:
            return False, False, []

    async def test_old_aggregator_supports_force_interrupt(self):
        """Old aggregator pushes InterruptionFrame on trigger_interruption=True."""
        ctx, harness = create_old_aggregator()
        has_param, has_frame, types = await self._test_trigger_interruption_pushes_interrupt_frame(ctx, harness)
        assert has_param, "Old aggregator must accept trigger_interruption parameter"
        assert has_frame, (
            f"Old aggregator must push InterruptionFrame. Got: {types}"
        )

    async def test_universal_aggregator_behavior(self):
        """Universal aggregator behavior for force-interrupt.
        Currently push_aggregation has no trigger_interruption param."""
        ctx, harness = create_universal_aggregator()
        has_param, has_frame, types = await self._test_trigger_interruption_pushes_interrupt_frame(ctx, harness)
        assert not has_param, (
            "Universal aggregator does not support trigger_interruption (known gap). "
            "When this fails, the gap has been fixed."
        )


# ============================================================================
# CUSTOMIZATION 6: Stale Aggregation Cleanup on New Speech
# ============================================================================
# INTUITION:
# When a user starts speaking AGAIN (new VAD event), any leftover aggregation
# from the previous utterance must be cleared. Otherwise, stale text gets
# prepended to the new utterance.
#
# Example without cleanup:
#   1. User says "hello" → transcription arrives, aggregation = "hello"
#   2. Before timeout fires, user starts speaking again
#   3. User says "goodbye" → aggregation = "hello goodbye" (wrong!)
#
# The old aggregator clears aggregation on UserStartedSpeakingFrame.
# The universal aggregator does not — stale text leaks through.
# ============================================================================

class TestStaleAggregationCleanup(unittest.IsolatedAsyncioTestCase):
    """Verify stale text is cleared when user starts a new utterance."""

    async def _test_stale_text_cleared(self, context, harness):
        """After setting aggregation, UserStartedSpeakingFrame should clear it."""
        agg = harness.aggregator
        agg._aggregation = "stale leftover text"

        await agg._handle_user_started_speaking(UserStartedSpeakingFrame())
        return agg._aggregation

    async def test_old_aggregator_clears_stale(self):
        """Old aggregator clears stale aggregation on new speech."""
        ctx, harness = create_old_aggregator()
        remaining = await self._test_stale_text_cleared(ctx, harness)
        assert remaining == "", (
            f"Old aggregator should clear stale text. Remaining: '{remaining}'"
        )

    async def test_universal_aggregator_behavior(self):
        """Universal aggregator behavior on new speech with stale text.
        Currently it does NOT clear — stale text leaks into new utterance."""
        ctx, harness = create_universal_aggregator()
        remaining = await self._test_stale_text_cleared(ctx, harness)
        assert remaining == "stale leftover text", (
            "Universal aggregator does not clear stale aggregation (known gap). "
            f"Got: '{remaining}'. When this fails, the gap has been fixed."
        )


# ============================================================================
# CUSTOMIZATION 7: Aggregation Push Timestamp Tracking
# ============================================================================
# INTUITION:
# To decide whether a late transcription should interrupt (vs just push), we
# need to know when the LAST aggregation was pushed. If it was <1s ago, the
# user is rapidly submitting corrections — interrupt the bot.
# If >1s ago, this is a fresh utterance — just push normally.
#
# _last_aggregation_push_time enables this timing-based decision.
# ============================================================================

class TestAggregationPushTimestamp(unittest.IsolatedAsyncioTestCase):
    """Verify aggregation push records a timestamp for timing decisions."""

    async def _test_timestamp_recorded(self, context, harness):
        """_process_aggregation should record a timestamp after pushing."""
        agg = harness.aggregator
        agg._aggregation = "test message"

        before = time.time()
        await agg._process_aggregation()
        after = time.time()

        if hasattr(agg, "_last_aggregation_push_time"):
            t = agg._last_aggregation_push_time
            return True, before <= t <= after
        return False, False

    async def test_old_aggregator_records_timestamp(self):
        """Old aggregator records _last_aggregation_push_time."""
        ctx, harness = create_old_aggregator()
        has_attr, in_range = await self._test_timestamp_recorded(ctx, harness)
        assert has_attr, "Old aggregator must have _last_aggregation_push_time"
        assert in_range, "Timestamp must be set during _process_aggregation"

    async def test_universal_aggregator_behavior(self):
        """Universal aggregator behavior for push timestamp.
        Currently does NOT track timestamps."""
        ctx, harness = create_universal_aggregator()
        has_attr, _ = await self._test_timestamp_recorded(ctx, harness)
        assert not has_attr, (
            "Universal aggregator does not track push timestamps (known gap). "
            "When this fails, the gap has been fixed."
        )


if __name__ == "__main__":
    unittest.main()
