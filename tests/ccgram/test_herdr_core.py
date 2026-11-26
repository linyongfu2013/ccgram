"""Local isolation and safe input at the herdr-core boundary."""

from copy import deepcopy

import pytest

from ccgram.multiplexer import get_multiplexer
from ccgram.multiplexer.base import Multiplexer
from ccgram.multiplexer.herdr_core import HerdrCoreManager

CORE = "a" * 32


class Core:
    def __init__(self):
        self.id = CORE
        self.terminal = {
            "address": "t1",
            "state": "live",
            "cwd": "/repo",
            "labels": {},
            "cols": 80,
            "rows": 24,
            "name": "agent",
            "foreground": {"argv": ["claude"], "pid": 12, "cwd": "/repo"},
        }
        self.writes = []
        self.fail = False

    async def __call__(self, method, params, *, expected_core=None, timeout=10):
        if self.fail or (expected_core is not None and expected_core != self.id):
            raise OSError("unavailable or changed core")
        if method == "hello":
            return self.id, {}
        if method == "terminal.list":
            remote = dict(self.terminal, address="other/t1")
            return self.id, {"terminals": [deepcopy(self.terminal), remote]}
        if method == "terminal.get":
            assert params["terminal"] == "t1"
            return self.id, deepcopy(self.terminal)
        if method == "terminal.read":
            return self.id, {"text": "reply", "complete": False, "how": "screen"}
        self.writes.append((method, params))
        return self.id, {"turn": 1}


@pytest.fixture
def core():
    return Core()


async def test_local_discovery_and_core_scoped_identity(core):
    mux = HerdrCoreManager(rpc=core)
    [target] = await mux.list_windows()
    assert target.topic_eligible
    assert isinstance(get_multiplexer("herdr-core"), Multiplexer)
    assert await mux.find_window_by_id("other/t1") is None
    assert not await mux.send("t1", "wrong identity")
    core.id = "b" * 32
    assert not await mux.send(target.window_id, "wrong core")
    assert not core.writes


async def test_send_once_and_refuse_agent_replaced_by_shell(core):
    mux = HerdrCoreManager(rpc=core)
    [target] = await mux.list_windows()
    assert await mux.send(target.window_id, "hello\nworld")
    assert core.writes == [
        ("terminal.send", {"terminal": "t1", "text": "hello\nworld"})
    ]
    core.terminal["foreground"]["argv"] = ["zsh"]
    assert not await mux.send(target.window_id, "must not become a shell command")
    assert len(core.writes) == 1
    assert await mux.list_windows() == []
    windows = await mux.list_windows_for_reconciliation()
    assert windows is not None
    [live] = windows
    assert not live.topic_eligible  # a shell is alive, not a reason to delete its topic


async def test_uncertain_send_is_not_retried(core):
    async def uncertain(method, params, **kwargs):
        result = await core(method, params, **kwargs)
        if method == "terminal.send":
            raise TimeoutError("delivery indeterminate")
        return result

    mux = HerdrCoreManager(rpc=uncertain)
    [target] = await mux.list_windows()
    with pytest.raises(TimeoutError):
        await mux.send(target.window_id, "once")
    assert len(core.writes) == 1


async def test_capture_incomplete_and_unavailable_listing(core):
    mux = HerdrCoreManager(rpc=core)
    [target] = await mux.list_windows()
    capture = await mux.capture_scrollback(target.window_id)
    assert capture is not None
    assert capture.text == "reply" and capture.truncated
    assert await mux.capture_pane(target.window_id) is None
    core.fail = True
    assert await mux.list_windows_for_reconciliation() is None


async def test_cross_target_and_paste_without_submit_fail_closed(core):
    mux = HerdrCoreManager(rpc=core)
    [target] = await mux.list_windows()
    assert not await mux.send_to_pane(target.window_id, "oops", window_id="other")
    assert not await mux.send(target.window_id, "draft", enter=False)
    assert not core.writes
    assert await mux.send(target.window_id, "C-c", literal=False, enter=False)
    assert core.writes == [("terminal.keys", {"terminal": "t1", "keys": ["ctrl+c"]})]


async def test_presence_does_not_delete_bindings_when_core_changes(core):
    from ccgram.multiplexer.reconciliation import window_presence

    mux = HerdrCoreManager(rpc=core)
    [target] = await mux.list_windows()
    assert await window_presence(target.window_id, mux) is True
    core.id = "b" * 32
    assert await window_presence(target.window_id, mux) is None


async def test_creation_is_local_detached_and_does_not_keep_shell(tmp_path, core):
    async def launch(method, params, **kwargs):
        if method == "terminal.run":
            core.writes.append((method, params))
            return CORE, core.terminal
        return await core(method, params, **kwargs)

    mux = HerdrCoreManager(rpc=launch)
    ok, _, _, target = await mux.create_window(str(tmp_path), launch_command="claude")
    assert ok and target.startswith(f"hc-v1-{CORE}-")
    _, params = core.writes[0]
    assert params["no_parent"] and params["no_notify"]
    assert params["keep"] is False and params["wait"] is False
    assert "on" not in params and "caller" not in params


async def test_malformed_local_facts_are_not_proof_of_absence(core):
    mux = HerdrCoreManager(rpc=core)
    core.terminal["state"] = "unexpected"
    assert await mux.list_windows_for_reconciliation() is None
