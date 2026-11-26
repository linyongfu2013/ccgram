# Local herdr-core Implementation Plan

> Execute tasks in this session, with focused review and verification.

**Goal:** Bind local herdr-core agents to CCGram and send prompts / synchronize replies.
**Architecture:** Independent backend and bounded JSON-RPC transport, existing provider hooks and transcript pipeline. Local-only stable core+terminal IDs. Polling for v1.
**Tech Stack:** Python 3.14, asyncio, subprocess, JSON-RPC, pytest.

- [x] Register the new backend/transport paths in `.archfit.yaml` (user approved); check imports with archfit.
- [x] Add failing behavioral tests in `tests/ccgram/test_herdr_core.py`: local discovery, wrong core/remote refusal, agent-to-shell refusal, send once, incomplete capture, unavailable reconciliation.
- [x] Implement `src/ccgram/multiplexer/herdr_core_rpc.py`: connect subprocess, correlated handshake and requests, bound frames and deadlines, teardown on cancellation, no retries; synchronous hook entrypoint.
- [x] Implement `src/ccgram/multiplexer/herdr_core.py`: Multiplexer contract, safe discovery/input/capture/creation, capabilities and unsupported features.
- [x] Register backend in `multiplexer/registry.py`, add HC_TERMINAL_ID self identity in `self_identify.py`, wire hook resolution in `hook.py` and missing-map recovery.
- [x] Add hook/transcript integration test, extend existing contract tests; run focused suite and inspect failures.
- [x] Add `doctor_cmd.py` health dispatch, `.env.example` and setup documentation; test doctor without tmux.
- [x] Validate against disposable local terminal, including real send/read and hook/transcript identity without sending Telegram messages.
- [x] Run ruff, pyright, dependency and architecture checks, necessary unit/integration tests; report pass/fail/skip and exact diff statistics.

Commands: `uv run pytest -q tests/ccgram/test_herdr_core.py tests/ccgram/test_herdr_core_rpc.py tests/ccgram/test_herdr_core_hooks.py tests/ccgram/test_multiplexer_contract.py`; `make lint typecheck deptry arch-guard`; `make test test-integration`; `archfit check`.

Review refinements: register strict core target validation in reconciliation and
session-map parsing; add herdr-core lifecycle prefix. Use HC identity before
inherited locators and never fall back on probe failure. Recover missing maps for
herdr-core on later hooks. Preserve incomplete history as truncated. Creation
uses no_parent/no_notify=true, keep/wait=false. Send deadline is 90s. A targeted
presence probe returns unknown for a different core, preventing topic deletion.

## Final verification

- `make lint typecheck deptry arch-guard`: passed; 1001 architecture tests.
- `archfit check --policy .archfit.yaml`: passed using the user-approved candidate
  module registration. Default check refuses policy changes pending owner review.
- `make test`: 9614 passed, 25 skipped, 1 failure in the existing macOS native code
  identity test (`Native code identity refused: -67050`), reproduced on base.
- `HERDR_CORE_TEST=1 make test-integration`: 413 passed, 9 skipped, 18 failures in
  existing tmux topic-mark tests, all reproduced on the untouched base checkout.
- Real local core smoke passed: disposable compiled agent, native input, real
  hook process, persisted target/transcript, incremental reply; terminal removed.
  This is deterministic protocol validation, not a real LLM/Telegram acceptance run.
- Independent code review: no remaining blocking findings. Input guard/dispatch
  is not atomic, as documented. No push or remote CI run performed.

Review fixes also add submit-only capability gating and preserve core mappings
across endpoint switches. Tests were kept focused on identity, input safety,
reply persistence, and resource cleanup. The existing larger backend contract
files were read in full; their unrelated tests were retained for this feature.
