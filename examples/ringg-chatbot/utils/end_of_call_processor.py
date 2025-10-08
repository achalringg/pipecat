import asyncio
import time
from typing import Awaitable, Callable, Dict, Optional

from loguru import logger

from pipecat.frames.frames import (
    BotSpeakingFrame,
    CancelFrame,
    EndFrame,
    Frame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    StartFrame,
    StartInterruptionFrame,
    STTMuteFrame,
    TextFrame,
    TTSSpeakFrame,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor


class EndOfCallNoticeProcessor(FrameProcessor):
    """Schedules and delivers a pre-hangup announcement, then ends the call.

    Behavior
    - On StartFrame: Schedules a task to run at (``max_call_length`` − ``lead_secs``).
    - At trigger time: If ``skip_cb()`` returns True (e.g., LLM already invoked an end-call
      function), the processor does nothing. Otherwise it:
        1) Pushes ``StartInterruptionFrame`` downstream to cut any ongoing bot speech
        2) Pushes ``STTMuteFrame(mute=True)`` upstream so user speech does not interrupt
        3) Infers the language from recent LLM assistant output and selects the best message
        4) Pushes a ``TTSSpeakFrame`` with the message
        5) Waits ~0.5s of ``BotSpeakingFrame`` inactivity and then calls ``end_call_cb()``
    - On End/Cancel: Cancels the scheduled task and stops cleanly.

    Language selection
    - ``end_texts`` keys may be either:
        - 2-letter base language codes (e.g., ``"en"``, ``"hi"``, ``"nl"``, ``"fr"``, ``"ar"``,
          ``"te"``, ``"ta"``, ``"kn"``, ``"ml"``, ``"bn"``, ``"gu"``, ``"pa"``, ``"or"``, ``"es"``)
        - Locale-like codes that include region (e.g., ``"en-IN"``, ``"hi-IN"``)
      Internally we normalize keys to the base 2-letter code by splitting on ``-``/``_`` and
      lowercasing. For example, ``"en-IN"`` and ``"en_US"`` become ``"en"``.
    - ``allowed_langs`` must be a set of base 2-letter codes the current call is willing to
      use (e.g., built from ``call_config.language`` and ``call_config.add_langs``). If the
      detected language is not in ``allowed_langs``, we fall back to the English message if
      present, otherwise the first available entry in ``end_texts``.

    Example
        >>> end_texts = {
        ...     "en-IN": "We’re wrapping up this call.",
        ...     "hi-IN": "यह कॉल समाप्त हो रही है.",
        ...     "ar": "سيتم إنهاء المكالمة."
        ... }
        >>> allowed = {"en", "hi"}  # From call_config.language/add_langs -> base 2-letter codes
        >>> proc = EndOfCallNoticeProcessor(
        ...     enabled=True,
        ...     end_texts=end_texts,
        ...     lead_secs=12,
        ...     max_call_length=300,
        ...     end_call_cb=my_end_call_callback,
        ...     skip_cb=lambda: "end_call_called" in function_call_monitor,
        ...     allowed_langs=allowed,
        ... )
    """

    def __init__(
        self,
        *,
        enabled: bool,
        end_texts: Dict[str, str],
        lead_secs: int,
        max_call_length: int,
        end_call_cb: Callable[[], Awaitable[None]],
        skip_cb: Optional[Callable[[], bool]] = None,
        allowed_langs: Optional[set[str]] = None,
        **kwargs,
    ):
        """Create an EndOfCallNoticeProcessor.

        Parameters
        - enabled: Whether to enable the notice logic.
        - end_texts: Mapping of language → message text. Keys can be either base 2-letter codes
          (``"en"``, ``"hi"``) or locale codes (``"en-IN"``, ``"hi-IN"``). Internally normalized to
          base 2-letter codes when choosing a message.
        - lead_secs: How many seconds before ``max_call_length`` to play the notice.
        - max_call_length: Maximum call duration in seconds (telephony cutoff).
        - end_call_cb: Async callback invoked after the notice finishes playing. Should perform
          provider-specific hangup/termination.
        - skip_cb: Optional predicate. If it returns True at trigger time, the notice is skipped
          (e.g., if an LLM tool is already ending the call).
        - allowed_langs: Set of base 2-letter language codes that are allowed for this call. If
          a detected language is not in this set, we will fall back to English or the first
          available entry in ``end_texts``.
        """
        super().__init__(**kwargs)
        self._enabled = enabled and bool(end_texts)
        self._end_texts = end_texts or {}
        self._lead_secs = max(1, int(lead_secs))
        self._max_len = max(1, int(max_call_length))
        self._end_call_cb = end_call_cb
        self._skip_cb = skip_cb or (lambda: False)
        self._allowed_langs = {l.lower() for l in (allowed_langs or set())}

        self._schedule_task: Optional[asyncio.Task] = None
        self._waiting_for_notice = False
        self._last_bot_speaking_time: Optional[float] = None
        # Track last two assistant utterances to infer language
        self._in_llm_response: bool = False
        self._curr_utt: list[str] = []
        self._last_utts: list[str] = []

    async def cleanup(self):
        await super().cleanup()
        if self._schedule_task:
            await self.cancel_task(self._schedule_task)
            self._schedule_task = None

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)

        # Handle lifecycle frames
        if isinstance(frame, (EndFrame, CancelFrame)):
            await self.push_frame(frame, direction)
            if self._schedule_task:
                await self.cancel_task(self._schedule_task)
                self._schedule_task = None
            return

        # Always pass through frames
        await self.push_frame(frame, direction)

        # Start scheduling after pipeline start
        if isinstance(frame, StartFrame) and self._enabled and not self._schedule_task:
            # Compute relative wait: if lead >= max, schedule at 10s as fallback
            target = (self._max_len - self._lead_secs) if self._lead_secs < self._max_len else 10
            target = max(0, target)
            self._schedule_task = self.create_task(
                self._schedule_after(target), "graceful_end_of_call_notice"
            )

        # Track bot speaking activity to detect idle after final message
        if self._waiting_for_notice and isinstance(frame, BotSpeakingFrame):
            self._last_bot_speaking_time = time.time()

        # Capture assistant utterances to infer language
        if isinstance(frame, LLMFullResponseStartFrame):
            self._in_llm_response = True
            self._curr_utt.clear()
        elif isinstance(frame, TextFrame) and self._in_llm_response:
            if frame.text:
                self._curr_utt.append(str(frame.text))
        elif isinstance(frame, LLMFullResponseEndFrame) and self._in_llm_response:
            text = "".join(self._curr_utt).strip()
            if text:
                self._last_utts.append(text)
                self._last_utts = self._last_utts[-2:]
            self._curr_utt.clear()
            self._in_llm_response = False

    def _choose_text(self, preferred_lang: Optional[str]) -> str:
        # Normalize keys to 2-letter base codes
        texts: Dict[str, str] = {}
        for k, v in self._end_texts.items():
            if not isinstance(k, str):
                continue
            base = k.split("-")[0].split("_")[0].lower()
            texts[base] = str(v)
        if not texts:
            return "Call ending."
        # Preferred
        if preferred_lang and preferred_lang in texts:
            return texts[preferred_lang]
        # English fallback
        if "en" in texts:
            return texts["en"]
        # Any available
        return next(iter(texts.values()))

    def _detect_lang_from_recent_text(self) -> Optional[str]:
        if not self._last_utts:
            return None
        sample = self._last_utts[-1]
        if len(sample) < 10 and len(self._last_utts) >= 2:
            sample = self._last_utts[-2] + "\n" + sample

        # Arabic script blocks
        if any(
            ("\u0600" <= ch <= "\u06ff")
            or ("\u0750" <= ch <= "\u077f")
            or ("\u08a0" <= ch <= "\u08ff")
            or ("\ufb50" <= ch <= "\ufdff")
            or ("\ufe70" <= ch <= "\ufeff")
            for ch in sample
        ):
            return "ar"

        # Indic scripts → map to 2-letter codes
        ranges = [
            ((0x0980, 0x09FF), "bn"),  # Bengali/Assamese
            ((0x0A00, 0x0A7F), "pa"),  # Gurmukhi
            ((0x0A80, 0x0AFF), "gu"),  # Gujarati
            ((0x0B00, 0x0B7F), "or"),  # Odia
            ((0x0B80, 0x0BFF), "ta"),  # Tamil
            ((0x0C00, 0x0C7F), "te"),  # Telugu
            ((0x0C80, 0x0CFF), "kn"),  # Kannada
            ((0x0D00, 0x0D7F), "ml"),  # Malayalam
            ((0x0900, 0x097F), "hi"),  # Devanagari
        ]
        for (start, end), code in ranges:
            if any(start <= ord(ch) <= end for ch in sample):
                return code

        # Spanish punctuation/diacritics
        if any(ch in sample for ch in "ñÑáéíóúÁÉÍÓÚüÜ¡¿"):
            return "es"
        # French diacritics/ligatures
        if any(ch in sample for ch in "àâçéèêëîïôûùüÿœæÀÂÇÉÈÊËÎÏÔÛÙÜŸŒÆ"):
            return "fr"
        # Dutch heuristic via common short words
        low = sample.lower()
        hits = sum(
            w in low
            for w in [" de ", " het ", " een ", " van ", " jij ", " niet ", " ook ", " maar "]
        )
        if hits >= 3:
            return "nl"
        return None

    async def _wait_bot_idle(self, idle_secs: float = 0.5):
        # Wait until we've seen bot speaking and then idle for 'idle_secs'
        while True:
            await asyncio.sleep(0.2)
            if self._last_bot_speaking_time is None:
                continue
            elapsed = time.time() - self._last_bot_speaking_time
            if elapsed >= idle_secs:
                break

    async def _schedule_after(self, seconds: float):
        try:
            self.logger.debug(f"EndOfCallNotice: scheduled in {seconds:.2f}s")
            await asyncio.sleep(seconds)

            # Skip if application flow already initiated an end_call (e.g., tool call)
            try:
                if self._skip_cb():
                    self.logger.debug("EndOfCallNotice: skipped (end_call already in progress)")
                    return
            except Exception as e:
                self.logger.warning(f"EndOfCallNotice: skip_cb failed: {e}")

            # Interrupt ongoing bot speech and mute user STT
            try:
                # TODO: This can cause an issue if Vociemail detector is false, user jus stopped speaking and stt triggers any Transcript frame just after this. So we might need to send interuption frame upstream too.
                await self.push_frame(STTMuteFrame(mute=True), FrameDirection.UPSTREAM)
                await self.push_frame(StartInterruptionFrame(), FrameDirection.DOWNSTREAM)
            except Exception as e:
                self.logger.warning(f"EndOfCallNotice: interruption/mute failed: {e}")

            # Determine preferred language from recent assistant output and TTS capability
            preferred_lang = self._detect_lang_from_recent_text()
            if preferred_lang and self._allowed_langs and preferred_lang not in self._allowed_langs:
                self.logger.error(
                    f"EndOfCallNotice: detected '{preferred_lang}' not in allowed {sorted(self._allowed_langs)}; falling back"
                )
                preferred_lang = None

            # Speak message
            text = self._choose_text(preferred_lang)
            self.logger.debug(f"EndOfCallNotice: speaking final notice: {text}")
            self._waiting_for_notice = True
            self._last_bot_speaking_time = None
            await self.push_frame(TTSSpeakFrame(text), FrameDirection.DOWNSTREAM)

            # Wait for TTS to finish (observe BotSpeakingFrame idle)
            await self._wait_bot_idle(0.5)
            self._waiting_for_notice = False

            # Terminate the call using provided callback
            await self._end_call_cb()
        except asyncio.CancelledError:
            self.logger.info("EndOfCallNotice: schedule cancelled")
        except Exception as e:
            self.logger.exception(f"EndOfCallNotice error: {e}")
