# Upgrade v0.0.105 — Developer Assignments

> **Source**: [UPGRADE_TASKS.md](UPGRADE_TASKS.md)
> **Total Tasks (SG1–SG9)**: 76 active tasks
> **Split**: 2 developers working in parallel, zero merge conflicts
> **Estimated Timeline**: ~5-6 working days with 2 devs

---

## Branching Strategy

```
tags/v0.0.105  (upstream)
  │
  ├── git merge dv-stage  ──►  dv0.0.105  (merge branch — Dev A resolves all 47 conflicts here)
  │                                │
  │                                ├──►  dv0.0.105-core   (Dev A — framework-only files)
  │                                │
  │                                └──►  dv0.0.105-app    (Dev B — app, services, deps files)
  │                                │
  │                          merge both back into dv0.0.105 (NO conflicts — disjoint file sets)
  │                                │
  │                                ▼
  │                            dv-stage  (PR)
  │                                │
  │                                ▼
  │                            dv-main   (PR, after staging validates)
```

### Why This Works (Zero Conflicts)

1. **Phase 0**: Dev A does the single `git merge dv-stage` and resolves all 47 upstream conflicts. This is sequential — one person, one branch. Pushes `dv0.0.105`.
2. **Phase 1**: Both devs branch off `dv0.0.105`. Each dev owns a **strictly disjoint set of files** (listed below). No file appears in both lists.
3. **Phase 2**: Both branches merge back into `dv0.0.105` cleanly because they touched completely different files.

---

## File Ownership Rules (STRICT — NO OVERLAP)

> If a file is not listed under either dev, **nobody touches it** — it was already correctly resolved in the merge.

### Dev A Owns (Framework Core)

These are all under `src/pipecat/`. Dev A makes post-merge fixes, breaking change adaptations, and fork feature verification **only in these files**:

```
src/pipecat/frames/frames.py
src/pipecat/processors/stt_service.py
src/pipecat/processors/stt_mute_filter.py
src/pipecat/processors/base_output.py
src/pipecat/processors/llm_response.py
src/pipecat/processors/llm_response_universal.py
src/pipecat/processors/frame_processor.py
src/pipecat/processors/transcript_processor.py
src/pipecat/transports/fastapi.py
src/pipecat/services/openai/base_llm.py
src/pipecat/services/tts_service.py          (if supports_word_timestamps removal needed)
```

### Dev B Owns (App, Custom Services, Deps)

```
# Custom services & serializers
src/pipecat/services/ringg/**
src/pipecat/services/vistaar/**
src/pipecat/services/salesforce/**
src/pipecat/services/azure/stt.py
src/pipecat/serializers/custom.py
src/pipecat/serializers/vi.py
src/pipecat/serializers/convox.py
src/pipecat/serializers/asterisk_chan_websocket_original.py
src/pipecat/serializers/tatatele.py
src/pipecat/extensions/voicemail/**
src/pipecat/metrics/connection_metrics.py

# Application layer (entire directory)
examples/ringg-chatbot/**

# Dependencies & packaging
pyproject.toml                (ONLY version pins & extras — not package name/identity, that's done in merge)
uv.lock
Dockerfile / docker-compose*
requirements.txt              (under examples/ringg-chatbot/)
remote-requirements.txt       (under examples/ringg-chatbot/)
```

### If a task requires a file owned by the other dev

**Don't touch it.** Create an issue/note and hand it off. Example: if Dev B discovers `frame_processor.py` needs a fix while testing custom services, Dev B documents it and Dev A applies the fix.

---

## Phase 0: Merge (Dev A solo, Dev B prepares)

> **Duration**: Day 1–2
> **Dev A**: Resolves all 47 merge conflicts on `dv0.0.105`
> **Dev B**: Studies Deepgram SDK v6 docs, drafts app migration plan, sets up test environments

### Dev A — Merge Tasks

| Task | Description | What Changes |
|------|-------------|--------------|
| **1.1** | Study prior `dv0.0.102`/`dv0.0.103` branches — which conflicts were resolved, what failed. | No code changes. Knowledge gathering. |
| **1.2** | Pull latest `dv-stage` and `dv-main`, verify both clean. | No code changes. Git state verification. |
| **1.3** | Run `pytest tests/` and record pass/fail baseline. | Creates `pre-upgrade-test-results.txt`. |
| **1.4** | Tag `dv-stage` as `pre-upgrade-backup` — the rollback point. | New git tag pushed. |
| **1.5** | Add upstream remote, fetch tags, verify `v0.0.105` exists. | Git remote config only. |
| **2.1** | `git checkout -b dv0.0.105 tags/v0.0.105` | New branch from upstream tag. |
| **2.2** | `git merge dv-stage` — triggers ~47 conflicts. | Merge commit started. |
| **2.3** | Resolve `frames/frames.py` (4 hunks) — Accept upstream's `context_id`, `append_to_context` (replaces `add_to_llm_context`). Re-add `message_id` on `TranscriptionMessage`, `DTMFUpdateSettingsFrame`. | Upstream frame changes accepted, custom frames preserved. |
| **2.4** | Resolve `stt_service.py` (3 hunks) — Accept upstream's `cleanup()`, typed settings, keepalive. Re-integrate voicemail detect metadata, `_first_speech_handled`, `BotStoppedSpeakingFrame` handler. | New upstream structure with voicemail detection re-applied. |
| **2.5** | Resolve `stt_mute_filter.py` (4 hunks) — Accept upstream's `set()` for `_function_call_in_progress`. Re-add `BOT_ONLY` enum, voicemail flags, DTMF capture flags. | Upstream refactoring accepted, custom strategies preserved. |
| **2.6** | Resolve `base_output.py` (4 hunks) — Keep our timing constants (0.30s, 0.12s). Accept upstream's refactored bot speaking methods. Re-apply `on_output_terminated` event. | Our timing constants kept, upstream structure accepted. |
| **2.7** | Resolve `llm_response.py` (1 hunk) — Simple import conflict for `StartInterruptionFrame`. | Import updated. Trivial. |
| **2.8** | Resolve `llm_response_universal.py` (2 hunks) — Accept upstream's `append_to_context` handling. | Old `add_to_llm_context` filter removed. |
| **2.9** | Resolve `frame_processor.py` (9 hunks) — Accept all upstream new methods. Re-apply `self.logger` + `call_id` binding. | Many upstream methods added, logger binding preserved. |
| **2.10** | Resolve `azure/stt.py` (9 hunks) — Accept upstream's typed settings. Preserve custom features (PhraseListGrammar, languages, endpoint_id) in new structure. | Upstream `AzureSTTSettings` adopted, 4 custom features adapted. |
| **2.11** | Resolve `fastapi.py` (5 hunks) — Accept upstream, re-apply `_conversation_id` tracking + `WebSocketDisconnect`. | Upstream accepted, conversation tracking preserved. |
| **2.12** | Resolve `transcript_processor.py` (2 hunks) — Accept upstream, re-apply `FunctionCallTrackingFrame` if used. | Upstream accepted, tracking preserved. |
| **2.13** | Resolve `openai/base_llm.py` (2 hunks) — Accept upstream, verify `max_completion_tokens`. | Upstream accepted. |
| **2.14** | Resolve 19 Category A service files — `git checkout --theirs` for all. Our only changes were minor logger tweaks. | 19 files fully replaced with upstream. |
| **2.15** | Resolve `pyproject.toml` — Accept upstream deps, keep `dv-pipecat-ai` name and self-references. | Deps updated, package identity preserved. |
| **2.16** | Resolve CI workflows (4 files) — Keep ours entirely. | No changes to CI. |
| **2.17** | Resolve `.gitignore`, `CLAUDE.md` — Merge additions, keep ours. | Minor additions at most. |
| **2.18** | Resolve `soniox/stt.py` — Accept upstream entirely. | File replaced with upstream. |
| **2.19** | Resolve Category D files (6 files) — Accept upstream. | 6 files replaced with upstream. |

**After completing all merges**: `git push origin dv0.0.105`

### Dev B — Preparation Tasks (During Phase 0)

| Task | Description |
|------|-------------|
| Study Deepgram SDK v6 docs | Understand `DeepgramInputParams`, `DeepgramSTTSettings`, new connection API. Draft migration for `utils/stt.py`. |
| Study upstream custom service base class changes | Read new `STTService`, `LLMService`, `FrameSerializer` base classes to understand what abstract methods/signatures changed. |
| Prepare test plan | Set up test credentials for Ringg STT, Vistaar LLM, Salesforce LLM. Prepare test call scripts. |
| Review Docker changes | Understand impact of `transformers` + `onnxruntime` as core deps (~700MB). Check current infra limits. |

---

## Phase 1: Parallel Work (Both devs, separate branches)

> **Duration**: Day 2–4
> **Dev A**: `git checkout -b dv0.0.105-core dv0.0.105`
> **Dev B**: `git checkout -b dv0.0.105-app dv0.0.105`

---

### Dev A — `dv0.0.105-core` Branch

**Files touched**: Only `src/pipecat/` core files listed in ownership section above.
**Focus**: Post-merge verification, breaking change fixes, fork feature hardening.

#### Breaking Change Adaptations

| Task | Description | What Changes | Files Modified |
|------|-------------|--------------|----------------|
| **3.2** | TTS `run_tts()` requires `context_id` — Verify no custom TTS overrides need updating. If any found in core, fix signature. | Add `context_id` param if any override exists. Likely no changes. | `src/pipecat/services/tts_service.py` (if needed) |
| **3.3** | Remove `supports_word_timestamps` from TTS init — Grep `src/pipecat/` for usage, remove. | Parameter removed from any core `TTSService.__init__()` calls. | `src/pipecat/services/tts_service.py` (if found) |

#### Fork Feature Verification & Hardening

| Task | Description | What Changes | Files Modified |
|------|-------------|--------------|----------------|
| **4.1** | Verify voicemail detection in `stt_service.py` — Confirm `_voicemail_detect` flag, `_first_speech_handled`, `BotStoppedSpeakingFrame` handler all work correctly in the new upstream structure. Fix if merge left anything broken. | Post-merge fixes to voicemail logic if needed. | `src/pipecat/processors/stt_service.py` |
| **4.2** | Verify voicemail in `stt_mute_filter.py` — Confirm `_voicemail_detection_enabled` flag, `MUTE_UNTIL_FIRST_BOT_COMPLETE` interaction. | Post-merge fixes if needed. | `src/pipecat/processors/stt_mute_filter.py` |
| **4.3** | Verify DTMF capture strategy — Confirm `DTMF_CAPTURE` enum, `_dtmf_capture_active`, Start/EndDTMFCaptureFrame handlers. | Post-merge fixes if needed. | `src/pipecat/processors/stt_mute_filter.py` |
| **4.4** | Verify BOT_ONLY mute strategy — Confirm `BOT_ONLY` enum value present and functional. | Post-merge fixes if needed. | `src/pipecat/processors/stt_mute_filter.py` |
| **4.5** | Verify call-ID logger binding in `frame_processor.py` — Confirm `self.logger`, `call_id` extraction from StartFrame, loguru binding per-call. | Post-merge fixes if needed. | `src/pipecat/processors/frame_processor.py` |
| **4.7** | Verify output termination events in `base_output.py` — Confirm `on_output_terminated` event fires on EndFrame/CancelFrame. | Post-merge fixes if needed. | `src/pipecat/processors/base_output.py` |
| **4.8** | Verify Bot VAD timing constants — Confirm `BOT_VAD_STOP_SECS=0.30`, `FIRST_BOT_VAD_STOP_SECS=0.12` survived merge. | Post-merge fixes if needed. | `src/pipecat/processors/base_output.py` |

#### Verification (no file changes)

| Task | Description | What Changes |
|------|-------------|--------------|
| **3.8** | Grep for `InterruptionFrame.complete()` usage — Should find nothing. | No changes. Verification only. |
| **8.1** | Run `pytest tests/` — All must pass. Fix any framework-level test failures. | Test files only (if fixes needed). |

---

### Dev B — `dv0.0.105-app` Branch

**Files touched**: Only custom services, serializers, extensions, `examples/ringg-chatbot/`, and dep files listed in ownership section above.
**Focus**: Custom service compilation, app migration, dependency packaging.

#### Custom Component Fixes (SG5)

| Task | Description | What Changes | Files Modified |
|------|-------------|--------------|----------------|
| **5.1** | Ringg STT — Base class `STTService` changed (new abstract methods, settings type, keepalive). Fix compilation. `python -c "from pipecat.services.ringg.stt import RinggParrotSTTService"` must work. | Implement new abstract methods, adapt to new settings type. | `src/pipecat/services/ringg/stt.py` |
| **5.2** | Vistaar LLM — Base class `LLMService` changed (new settings, context handling). Fix compilation. | Adapt to new LLM interface, settings pattern. | `src/pipecat/services/vistaar/llm.py` |
| **5.3** | Salesforce LLM — Same base class changes as Vistaar + OAuth flow must still work. | Adapt to new LLM interface. | `src/pipecat/services/salesforce/llm.py` |
| **5.4** | 5 custom serializers — `FrameSerializer` now subclasses `BaseObject` (v0.0.101). Verify all 5 instantiate and serialize/deserialize correctly. | May need `BaseObject` inheritance added. | `src/pipecat/serializers/{custom,vi,convox,asterisk_chan_websocket_original,tatatele}.py` |
| **5.5** | Voicemail extension — `voicemail_detector.py` imports frames/processors. Verify all imports resolve after frame changes. | Fix import paths if needed. | `src/pipecat/extensions/voicemail/voicemail_detector.py` |
| **5.6** | Connection metrics — Check our `ServiceConnectionMonitor` doesn't conflict with upstream's new version. | Rename or merge if conflict found. | `src/pipecat/metrics/connection_metrics.py` |

#### Azure STT Custom Features (SG4.6)

| Task | Description | What Changes | Files Modified |
|------|-------------|--------------|----------------|
| **4.6** | Re-verify Azure STT enhancements — PhraseListGrammar, `additional_languages`, `endpoint_id`, `set_language()` all work with upstream's new `AzureSTTSettings`. Dev A resolved the merge conflict, Dev B verifies functionality and fixes if broken. | Adapt custom features to new typed settings if needed. | `src/pipecat/services/azure/stt.py` |

#### Breaking Changes (App-Level)

| Task | Description | What Changes | Files Modified |
|------|-------------|--------------|----------------|
| **3.1** | Deepgram SDK v4 → v6 — Rewrite STT initialization in app code. `from deepgram import LiveOptions` → `from pipecat.services.deepgram import DeepgramInputParams, DeepgramSTTSettings`. Migrate all options. | Complete rewrite of Deepgram STT initialization. | `examples/ringg-chatbot/utils/stt.py` |
| **3.4** | `transformers` + `onnxruntime` as core deps — Verify Docker build succeeds with ~700MB added. Check infra limits. | No code changes. Docker verification. | Dockerfile (if size optimization needed) |
| **3.5** | Set explicit `VADParams.stop_secs=0.8` — Upstream default changed 0.8 → 0.2. Must explicitly set to preserve behavior. | Add `VADParams(stop_secs=0.8)` to pipeline init. | `examples/ringg-chatbot/bot.py` |
| **3.6** | Verify Smart Turn V3 as default — Since we already use it, verify config matches production. | No code changes expected. | — |
| **3.7** | Set explicit `smart_format=True` for Deepgram — Default changed to False. We rely on smart formatting. | Add `smart_format=True` to Deepgram STT config. | `examples/ringg-chatbot/utils/stt.py` |

#### App Layer Updates (SG7)

| Task | Description | What Changes | Files Modified |
|------|-------------|--------------|----------------|
| **7.1** | `bot.py` — Update pipeline setup: explicit VAD params, Smart Turn config verification, verify `OpenAILLMContext` works (deprecated but functional), verify `FalSmartTurnAnalyzer` imports. | Pipeline init updated with explicit params. | `examples/ringg-chatbot/bot.py` |
| **7.2** | `utils/stt.py` — **Most impactful app change.** Deepgram `LiveOptions` → `DeepgramInputParams(DeepgramSTTSettings(...))`. Update all STT providers. Set `smart_format=True`. | Complete Deepgram init rewrite. All other STT providers verified. | `examples/ringg-chatbot/utils/stt.py` |
| **7.3** | `utils/tts.py` — Verify each TTS provider: Azure, ElevenLabs, Google, Deepgram (HTTP→WebSocket), Cartesia, Sarvam. Verify `TTSSpeakFrame` with `append_to_context`. | TTS init updates if needed. Deepgram TTS may need migration. | `examples/ringg-chatbot/utils/tts.py` |
| **7.4** | `utils/pipeline.py` — Verify `STTMuteFilter` and `UserIdleProcessor` import and init (deprecated but functional in v0.0.105). | No changes expected. Accept deprecation warnings. | `examples/ringg-chatbot/utils/pipeline.py` (if import fix needed) |
| **7.5** | Update `requirements.txt` — `deepgram-sdk>=6.0.1,<7` and other version pins. | Version pins updated. | `examples/ringg-chatbot/requirements.txt` |
| **7.6** | Update `remote-requirements.txt` — `dv-pipecat-ai==0.0.105.dev1`. | Version pin updated. | `examples/ringg-chatbot/remote-requirements.txt` |

#### Dependencies & Packaging (SG6)

| Task | Description | What Changes | Files Modified |
|------|-------------|--------------|----------------|
| **6.1** | Verify `pyproject.toml` — Confirm `dv-pipecat-ai` name, self-references, upstream deps all correct after Dev A's merge. Tweak custom extras if needed. | Version pin tweaks for custom extras only. | `pyproject.toml` |
| **6.2** | Verify `soxr` 0.5 → 1.0 API compatibility — Used for audio resampling in Smart Turn. | No code changes expected. | — |
| **6.3** | Verify `daily-python` 0.20 → 0.24 — 4 minor versions of WebRTC SDK. | No code changes expected. | — |
| **6.4** | Verify `azure-cognitiveservices-speech` 1.42 → 1.47 — Check PhraseListGrammar and language APIs. | No code changes expected. | — |
| **6.5** | Regenerate `uv.lock` — `uv lock` must resolve cleanly. | Lock file fully regenerated. | `uv.lock` |
| **6.6** | Docker build — Build image, verify size (~700MB larger), verify it runs. | No code changes expected. | Dockerfile (if optimization needed) |

---

## Phase 2: Integration & Testing (Both devs)

> **Duration**: Day 4–5

### Merge Branches Back

```bash
# Dev A finishes and pushes
git push origin dv0.0.105-core

# Dev B finishes and pushes
git push origin dv0.0.105-app

# Either dev merges both into dv0.0.105 (no conflicts — disjoint files)
git checkout dv0.0.105
git merge dv0.0.105-core    # clean
git merge dv0.0.105-app     # clean
git push origin dv0.0.105
```

### Testing (Split by Expertise)

#### Dev A Tests (Framework)

| Task | Description | What Changes |
|------|-------------|--------------|
| **8.1** | `pytest tests/` — All pass. Compare against baseline from task 1.3. | Fix test failures if any. |
| **8.5** | Voicemail detection e2e — Simulate voicemail scenario, verify STT behavior. | Validation only. |
| **8.6** | DTMF capture flow — Send DTMF frames, verify STT mutes, verify capture. | Validation only. |
| **8.7** | BOT_ONLY mute flow — Verify user STT permanently muted. | Validation only. |

#### Dev B Tests (App & Services)

| Task | Description | What Changes |
|------|-------------|--------------|
| **8.2** | Bot starts locally — `python server.py`, verify pipeline init, no import crashes. | Fix errors if found (in Dev B's files only). |
| **8.3** | Deepgram STT transcribes — Test call with SDK v6, verify transcription works. | Validation only. |
| **8.4** | Azure STT with vocab + language switch — Test PhraseListGrammar and runtime language switching. | Validation only. |
| **8.8** | Custom services connectivity — Ringg STT, Vistaar LLM, Salesforce LLM connect and respond. | Validation only. |
| **8.9** | TTS caching (Redis) — Verify cache hit/miss works. | Validation only. |
| **8.10** | Call metrics collection — Verify MetricsFrame pipeline works. | Validation only. |
| **8.11** | User idle timeout — Verify idle processor triggers. | Validation only. |
| **8.12** | Docker build — Build image, verify size, verify it runs. | Validation only. |

---

## Phase 3: Rollout (Both devs)

> **Duration**: Day 5–7

| Task | Owner | Description | What Changes |
|------|-------|-------------|--------------|
| **9.1** | Dev A | PR: `dv0.0.105` → `dv-stage`. Include conflict resolution summary, breaking changes, test results. | PR created. |
| **9.2** | Dev B | Merge PR. CI auto-builds and deploys to staging. | Staging updated. |
| **9.3** | Both | Monitor staging 24-48h — error rates, turn detection quality, latency (TTFB, TTFT), memory usage, custom service failures. | Fix issues as found. |
| **9.4** | Dev A | PR: `dv-stage` → `dv-main` after staging validates. | PR created. |
| **9.5** | Dev B | Canary deployment — route small % of traffic to new version. | Infra config change. |
| **9.6** | Both | Full rollout. Tag `v0.0.105`. PyPI versions become `0.0.105.devN`. | Production upgraded. |

---

## Timeline Summary

```
Day 1:
  Dev A: SG1 setup → SG2 merge + conflict resolution (all 47 files)
  Dev B: SG1 setup → Deepgram SDK v6 study, base class change study, test env prep

Day 2:
  Dev A: SG2 continued → push dv0.0.105 → branch dv0.0.105-core → start Phase 1
  Dev B: Branch dv0.0.105-app → SG5 custom services + SG6 deps

Day 3:
  Dev A: SG4 fork feature verification + SG3 breaking changes (core)
  Dev B: SG7 app layer updates + SG3 breaking changes (app)

Day 4:
  Dev A: Finish core → merge dv0.0.105-core → SG8 framework tests
  Dev B: Finish app → merge dv0.0.105-app → SG8 app tests

Day 5:
  Both: Integration testing on merged dv0.0.105 → SG9 PR + staging deploy

Day 6-7:
  Both: Staging monitoring → canary → full rollout
```

---

## Task Count Summary

| | Dev A | Dev B |
|---|---|---|
| **Phase 0: Setup + Merge** (SG1 + SG2) | 24 tasks | 0 (prep only) |
| **Phase 1: Core fixes** (SG3 + SG4) | 9 tasks | — |
| **Phase 1: App + Services + Deps** (SG3 + SG5 + SG6 + SG7) | — | 24 tasks |
| **Phase 2: Testing** (SG8) | 4 tasks | 8 tasks |
| **Phase 3: Rollout** (SG9) | 2 tasks | 2 tasks + 2 shared |
| **Total** | **39 tasks** | **34 tasks** |

Dev A is front-loaded (merge takes Day 1-2 solo), Dev B is back-loaded (most work starts Day 2). Overall workload is balanced at ~4-5 days each.

---

## Conflict Prevention Checklist

- [ ] Dev A and Dev B **never modify the same file** (see ownership lists)
- [ ] `pyproject.toml` — Dev A resolves in merge (2.15), Dev B only tweaks custom extras (version pins) if needed. If both need to touch it, Dev A goes first, Dev B rebases.
- [ ] If a bug is found in a file owned by the other dev, **don't fix it** — document it and hand off
- [ ] Both branches are based on the same `dv0.0.105` commit (the merge commit)
- [ ] Merge order doesn't matter: `core` first or `app` first both work since files are disjoint
