"""Exercise the actual line protocol and subprocess lifetime with a tiny peer."""

import asyncio
import json
import os
import sys

import pytest

from ccgram.multiplexer.herdr_core_rpc import request


@pytest.fixture
def peer(tmp_path):
    script = tmp_path / "peer.py"
    calls = tmp_path / "calls"
    script.write_text("""import json, os, sys, time
mode, log = sys.argv[1:]
for line in sys.stdin:
    q = json.loads(line)
    with open(log, 'a') as f:
        f.write(json.dumps({'method': q['method'], 'pid': os.getpid()}) + '\\n')
    if q['method'] == 'hello':
        r = {'core': {'id': 'a' * 32}, 'generation': 1,
             'methods': ['hello', 'terminal.send', 'terminal.list', 'terminal.get', 'terminal.read', 'terminal.keys']}
    else:
        if mode == 'wait': time.sleep(10)
        r = {'turn': 3}
    print(json.dumps({'jsonrpc': '2.0', 'id': 'wrong' if mode == 'bad-id' else q['id'], 'result': r}), flush=True)
""")
    return lambda mode: (sys.executable, str(script), mode, str(calls)), calls


async def test_handshake_correlates_and_pins_core_before_input(peer):
    command, log = peer
    core, result = await request(
        "terminal.send", {"terminal": "t1", "text": "hello"}, command=command("ok")
    )
    assert core == "a" * 32 and result == {"turn": 3}
    with pytest.raises(OSError, match="core"):
        await request(
            "terminal.send", {}, expected_core="b" * 32, command=command("ok")
        )
    assert [json.loads(x)["method"] for x in log.read_text().splitlines()] == [
        "hello",
        "terminal.send",
        "hello",
    ]


async def test_mismatched_reply_cannot_confirm_delivery(peer):
    command, _ = peer
    with pytest.raises(OSError, match="correlat"):
        await request("terminal.send", {}, command=command("bad-id"))


async def test_timeout_reaps_peer_without_replaying_send(peer):
    command, log = peer
    with pytest.raises(TimeoutError):
        await request("terminal.send", {}, timeout=0.2, command=command("wait"))
    records = [json.loads(x) for x in log.read_text().splitlines()]
    assert [x["method"] for x in records] == ["hello", "terminal.send"]
    with pytest.raises(ProcessLookupError):
        os.kill(records[-1]["pid"], 0)


async def test_cancellation_reaps_peer(peer):
    command, log = peer
    task = asyncio.create_task(request("terminal.send", {}, command=command("wait")))
    async with asyncio.timeout(2):
        while not log.exists() or "terminal.send" not in log.read_text():
            await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    pid = json.loads(log.read_text().splitlines()[-1])["pid"]
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
