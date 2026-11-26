"""Opt-in real core roundtrip using a disposable deterministic agent, not an LLM."""

import asyncio
import json
import os
import shlex
import shutil
import subprocess
import sys

import pytest

from ccgram.multiplexer.herdr_core import HerdrCoreManager
from ccgram.multiplexer.herdr_core_rpc import request
from ccgram.session_protocol.store import ProtocolStore
from ccgram.session_protocol.transcript_source import TranscriptSource

pytestmark = [pytest.mark.integration, pytest.mark.herdr]

# Named claude so foreground classification uses the same path as a real agent.
# It writes normal Claude JSONL and fires the installed hook command from inside
# its actual HC terminal. No API calls, credentials, or existing terminals used.
_PROGRAM = r"""
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
static void hook(char **v, const char *event) {
    FILE *p = popen(v[2], "w");
    if (!p) exit(2);
    fprintf(p, "{\"hook_event_name\":\"%s\",\"session_id\":\"4ad90c17-a228-4abb-a1f7-1e9907350f11\",\"cwd\":\"%s\",\"transcript_path\":\"%s\"}", event, v[3], v[1]);
    pclose(p);
}
int main(int argc, char **v) {
    if (argc != 4) return 2;
    FILE *f = fopen(v[1], "w"); fclose(f);
    hook(v, "SessionStart");
    puts("CCGRAM_CORE_READY"); fflush(stdout);
    char line[4096];
    while (fgets(line, sizeof(line), stdin)) {
        f = fopen(v[1], "a");
        fputs("{\"type\":\"assistant\",\"uuid\":\"reply-1\",\"message\":{\"id\":\"reply-1\",\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"local roundtrip reply\"}]}}\n", f);
        fclose(f);
        puts("local roundtrip reply"); fflush(stdout);
        hook(v, "Stop");
    }
    return 0;
}
"""


@pytest.mark.timeout(60)
async def test_real_local_send_hook_and_reply(tmp_path, monkeypatch):
    if os.environ.get("HERDR_CORE_TEST") != "1":
        pytest.skip("set HERDR_CORE_TEST=1 for a disposable local core terminal")
    if not shutil.which("herdr-core") or not shutil.which("cc"):
        pytest.skip("herdr-core and C compiler required")
    source = tmp_path / "agent.c"
    source.write_text(_PROGRAM)
    agent = tmp_path / "claude"
    subprocess.run(
        ["cc", str(source), "-o", str(agent)], check=True, capture_output=True
    )
    state = tmp_path / "state"
    monkeypatch.setenv("CCGRAM_DIR", str(state))
    transcript = tmp_path / "4ad90c17-a228-4abb-a1f7-1e9907350f11.jsonl"
    hook_command = shlex.join(
        [sys.executable, "-m", "ccgram.main", "hook", "--provider", "claude"]
    )
    mux = HerdrCoreManager()
    await mux.ensure_session()
    ok, message, _, target = await mux.create_window(
        str(tmp_path),
        window_name="ccgram-disposable-test",
        launch_command=shlex.join(
            [str(agent), str(transcript), hook_command, str(tmp_path)]
        ),
    )
    assert ok, message
    try:
        async with asyncio.timeout(15):
            while True:
                screen = await mux.capture_pane(target) or ""
                window = await mux.find_window_by_id(target)
                if "CCGRAM_CORE_READY" in screen and window and window.topic_eligible:
                    break
                await asyncio.sleep(0.1)
        assert await mux.send(target, "local smoke prompt"), await mux.foreground(
            target
        )
        async with asyncio.timeout(15):
            while (
                not (state / "session_map.json").exists() or not transcript.read_text()
            ):
                await asyncio.sleep(0.1)
        mapping = json.loads((state / "session_map.json").read_text())
        entry = mapping[f"herdr-core:{target}"]
        assert entry["transcript_path"] == str(transcript)
        assert "local roundtrip reply" in (await mux.capture_pane(target) or "")
        reader = TranscriptSource(
            target, transcript, entry["session_id"], "claude", None
        )
        store = ProtocolStore(tmp_path / "protocol.sqlite3")
        try:
            await reader.sync(store)
            assert reader.builder is not None
            assert reader.builder.messages()[0].parts[0].text == "local roundtrip reply"
        finally:
            store.close()
    finally:
        assert await mux.kill_window(target)
        core, address = target.removeprefix("hc-v1-").split("-", 1)
        await request("terminal.rm", {"terminal": address}, expected_core=core)
