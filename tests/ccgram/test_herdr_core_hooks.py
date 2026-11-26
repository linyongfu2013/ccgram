"""Hook identity through persisted session mapping into incremental replies."""

import io
import json
import sys
from types import SimpleNamespace

import pytest

from ccgram import hook
from ccgram.multiplexer import herdr_core
from ccgram.multiplexer.registry import detect_multiplexer_name
from ccgram.multiplexer.self_identify import resolve_self_identity
from ccgram.session_lifecycle import SessionLifecycle
from ccgram.session_map import parse_session_map
from ccgram.session_protocol.store import ProtocolStore
from ccgram.session_protocol.transcript_source import TranscriptSource

CORE = "a" * 32
TARGET = f"hc-v1-{CORE}-t1"


def test_core_context_wins_over_inherited_locators_and_never_falls_back():
    env = {"HC_TERMINAL_ID": "t1", "TMUX_PANE": "%1", "HERDR_PANE_ID": "w1:p1"}
    assert detect_multiplexer_name(env) == "herdr-core"

    def no_tmux(_):
        pytest.fail("must not resolve inherited tmux locator")

    identity = resolve_self_identity(
        env, tmux_query=no_tmux, herdr_core_query=lambda _: (TARGET, "agent")
    )
    assert identity is not None
    assert identity.session_window_key == f"herdr-core:{TARGET}"
    assert (
        resolve_self_identity(env, tmux_query=no_tmux, herdr_core_query=lambda _: None)
        is None
    )


def test_hook_rejects_remote_or_replaced_agent(monkeypatch):
    def reply(method, params, **kwargs):
        return CORE, {"address": "t1", "state": "live", "foreground": {"argv": ["zsh"]}}

    monkeypatch.setattr(herdr_core, "request_sync", reply)
    assert herdr_core.hook_target("remote/t1", "claude") is None
    assert herdr_core.hook_target("t1", "claude") is None


@pytest.mark.parametrize("event", ["SessionStart", "Stop"])
async def test_hook_mapping_drives_incremental_transcript_replies(
    tmp_path, monkeypatch, event
):
    state = tmp_path / "state"
    monkeypatch.setenv("CCGRAM_DIR", str(state))
    monkeypatch.setenv("HC_TERMINAL_ID", "t1")
    # All old locators may be inherited from the shell that started core.
    monkeypatch.setenv("HERDR_WORKSPACE_ID", "w1")
    monkeypatch.setenv("HERDR_PANE_ID", "w1:p1")
    session = "4ad90c17-a228-4abb-a1f7-1e9907350f11"
    transcript = tmp_path / f"{session}.jsonl"
    transcript.write_text("")
    monkeypatch.setattr(
        herdr_core,
        "request_sync",
        lambda *a, **kw: (
            CORE,
            {
                "address": "t1",
                "state": "live",
                "foreground": {"argv": ["claude"]},
                "labels": {},
            },
        ),
    )
    payload = {
        "hook_event_name": event,
        "session_id": session,
        "cwd": str(tmp_path),
        "transcript_path": str(transcript),
    }
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(payload)))
    assert hook._process_hook_stdin("claude") is not None
    raw = json.loads((state / "session_map.json").read_text())
    parsed = parse_session_map(raw, "herdr-core:")
    assert set(parsed) == {TARGET}
    assert parsed[TARGET]["transcript_path"] == str(transcript)
    lifecycle = SessionLifecycle()
    lifecycle._last_session_map = parsed
    assert lifecycle.resolve_session_id(f"herdr-core:{TARGET}") == session
    source = TranscriptSource(TARGET, transcript, session, "claude", None)
    store = ProtocolStore(tmp_path / "protocol.json")
    await source.sync(store)
    transcript.write_text(
        json.dumps(
            {
                "type": "assistant",
                "uuid": "reply-1",
                "message": {
                    "id": "message-1",
                    "role": "assistant",
                    "content": [{"type": "text", "text": "local agent reply"}],
                },
            }
        )
        + "\n"
    )
    await source.sync(store)
    assert source.builder is not None
    messages = source.builder.messages()
    assert len(messages) == 1
    assert messages[0].parts[0].text == "local agent reply"
    await source.sync(store)
    assert len(source.builder.messages()) == 1  # unchanged transcript is not replayed
    store.close()


def test_doctor_uses_core_without_tmux(monkeypatch):
    from ccgram import doctor_cmd
    from ccgram.multiplexer import get_multiplexer

    async def healthy():
        return None

    monkeypatch.setattr(get_multiplexer("herdr-core"), "ensure_session", healthy)
    assert doctor_cmd._check_herdr_core()[0] == doctor_cmd._PASS


def test_other_core_listing_cannot_prune_transcript_binding(tmp_path, monkeypatch):
    from ccgram.config import config
    from ccgram.session_map import SessionMapSync

    mapping = tmp_path / "session_map.json"
    original = {
        f"herdr-core:{TARGET}": {
            "session_id": "conversation",
            "provider_name": "claude",
        }
    }
    mapping.write_text(json.dumps(original))
    monkeypatch.setattr(config, "multiplexer_name", "herdr-core")
    monkeypatch.setattr(config, "session_map_file", mapping)
    monkeypatch.setattr(
        "ccgram.thread_router.thread_router",
        SimpleNamespace(all_bound_window_ids=lambda: [TARGET]),
    )
    SessionMapSync(schedule_save=lambda: None).prune_session_map(
        {f"hc-v1-{'b' * 32}-t1"}
    )
    assert json.loads(mapping.read_text()) == original
