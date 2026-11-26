"""Local herdr-core terminals behind the neutral Multiplexer contract.

Targets are core.id + terminal address, never names or remote routes. A terminal
can outlive its program: input additionally requires a live recognized agent.
The guard is not atomic with dispatch; identical-command restarts are not distinct
sessions. Provider hooks own conversation identity and transcript delivery.
"""

from __future__ import annotations

import asyncio
import os
import re
import shlex
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from pathlib import Path

from ..herdr_targets import HERDR_CORE_TARGET_RE
from ..topic_mark_types import TopicMarkWriteGuard, TopicMarkWriteWitness
from .base import (
    AgentStatus,
    CaptureResult,
    ForegroundInfo,
    MultiplexerCapabilities,
    MuxEvent,
    PaneDims,
    PaneInfo,
    TopicTargetResult,
    WindowRef,
    WorkspaceRef,
)
from .herdr_core_rpc import CoreRPCError, request, request_sync

_TARGET = HERDR_CORE_TARGET_RE
_ADDRESS = re.compile(r"t[0-9a-z]+")
_SEND_TIMEOUT = 90.0  # core waits up to 60s for a person's unfinished draft
_KEYS = {"Escape": "esc", "BSpace": "backspace", "BTab": "shift+tab", "Space": "space"}
RPC = Callable[..., Awaitable[tuple[str, dict]]]

_CAPABILITIES = MultiplexerCapabilities(
    name="herdr-core",
    ids_stable_across_restart=True,
    exposes_pane_tty=False,
    native_agent_status=True,
    read_max_lines=None,
    self_identify_env="HC_TERMINAL_ID",
    supports_event_stream=False,
    native_worktrees=False,
    supports_display_name_rebind=False,
    input_timeout_seconds=100.0,
    supports_paste_without_submit=False,
)


def _provider(record: Mapping) -> str:
    foreground = record.get("foreground")
    argv = foreground.get("argv") if isinstance(foreground, dict) else None
    if (
        not isinstance(argv, list)
        or not argv
        or not all(isinstance(x, str) for x in argv)
    ):
        return ""
    # Lazy: provider detection depends on the neutral multiplexer seam.
    from ..providers.process_detection import classify_provider_from_argv

    provider = classify_provider_from_argv(argv)
    return provider if provider != "shell" else ""


def _target(core: str, address: object) -> str | None:
    if not isinstance(address, str) or not _ADDRESS.fullmatch(address):
        return None
    return f"hc-v1-{core}-{address}"


def hook_target(address: str, provider: str) -> tuple[str, str] | None:
    """Resolve a hook only against a local live foreground agent."""
    if not _ADDRESS.fullmatch(address):
        return None
    try:
        core, record = request_sync("terminal.get", {"terminal": address})
        if (
            record.get("address") != address
            or record.get("state") != "live"
            or _provider(record) != provider
        ):
            return None
        target = _target(core, address)
        return (target, _label(record)) if target else None
    except OSError:
        return None


def _label(record: Mapping) -> str:
    labels = record.get("labels") or {}
    return str(
        labels.get("ccgram.name")
        or record.get("name")
        or labels.get("where")
        or record["address"]
    )


class HerdrCoreManager:
    """One local core, using fresh facts for input and authoritative liveness."""

    def __init__(self, *, rpc: RPC = request) -> None:
        self._rpc = rpc
        self._input_lock = asyncio.Lock()

    @property
    def capabilities(self) -> MultiplexerCapabilities:
        return _CAPABILITIES

    async def ensure_session(self) -> None:
        await self._rpc("hello", {})

    async def list_windows_for_reconciliation(self) -> list[WindowRef] | None:
        try:
            core, result = await self._rpc("terminal.list", {})
            records = result.get("terminals")
            if not isinstance(records, list):
                return None
            windows = []
            seen = set()
            for record in records:
                if not isinstance(record, dict):
                    return None
                address = record.get("address")
                if isinstance(address, str) and "/" in address:
                    continue  # remote machine/tN addresses are never local targets
                target = _target(core, address)
                if target is None or record.get("state") not in {"live", "finished"}:
                    return None
                if target in seen:
                    return None
                seen.add(target)
                if record.get("state") == "live":
                    windows.append(self._window(target, record))
            return windows
        except OSError, ValueError, TypeError, AttributeError:
            return None

    async def list_windows(self) -> list[WindowRef]:
        windows = await self.list_windows_for_reconciliation()
        if windows is None:
            raise OSError("Cannot confirm local herdr-core terminals")
        return [window for window in windows if window.topic_eligible]

    @staticmethod
    def _window(target: str, record: Mapping) -> WindowRef:
        foreground = record.get("foreground") or {}
        return WindowRef(
            window_id=target,
            window_name=_label(record),
            cwd=str(foreground.get("cwd") or record.get("cwd", "")),
            pane_current_command=_provider(record) or str(foreground.get("name", "")),
            pane_width=int(record.get("cols", 0)),
            pane_height=int(record.get("rows", 0)),
            topic_eligible=bool(_provider(record)),
            topic_markable=False,
        )

    async def _get(self, target: str) -> tuple[str, dict] | None:
        match = _TARGET.fullmatch(target)
        if match is None:
            return None
        core, address = match.groups()
        _, record = await self._rpc(
            "terminal.get", {"terminal": address}, expected_core=core
        )
        if record.get("address") != address or record.get("state") not in {
            "live",
            "finished",
        }:
            raise CoreRPCError("Invalid herdr-core terminal facts")
        return (core, record) if record["state"] == "live" else None

    async def window_exists(self, window_id: str) -> bool | None:
        if _TARGET.fullmatch(window_id) is None:
            return None
        try:
            return await self._get(window_id) is not None
        except CoreRPCError as exc:
            return False if exc.kind == "not_found" else None
        except OSError:
            return None

    async def find_window_by_id(self, window_id: str) -> WindowRef | None:
        try:
            found = await self._get(window_id)
            return self._window(window_id, found[1]) if found else None
        except OSError, ValueError, TypeError, AttributeError:
            return None

    async def send(
        self,
        window_id: str,
        text: str,
        *,
        enter: bool = True,
        literal: bool = True,
        raw: bool = False,
    ) -> bool:
        del raw  # raw must never bypass local/agent guards
        if literal and not enter:
            return False  # native send always submits; never silently submit a paste
        async with self._input_lock:
            try:
                found = await self._get(window_id)
            except OSError:
                return False  # input has not been attempted
            if not found or not _provider(found[1]):
                return False
            core, record = found
            params: dict[str, object] = {"terminal": record["address"]}
            if literal:
                method = "terminal.send"
                params["text"] = text
            else:
                method = "terminal.keys"
                key = _KEYS.get(text, text.lower())
                if text.startswith("C-"):
                    key = "ctrl+" + text[2:].lower()
                elif text.startswith("M-"):
                    key = "alt+" + text[2:].lower()
                params["keys"] = [key] + (["enter"] if enter else [])
            # Do not catch transport errors here: the action executor records unknown.
            _, result = await self._rpc(
                method, params, expected_core=core, timeout=_SEND_TIMEOUT
            )
            if type(result.get("turn")) is not int:
                raise OSError("herdr-core did not confirm input; delivery is uncertain")
            return True

    async def send_to_pane(
        self,
        pane_id: str,
        text: str,
        *,
        enter: bool = True,
        literal: bool = True,
        window_id: str | None = None,
        raw: bool = True,
    ) -> bool:
        if window_id is not None and pane_id != window_id:
            return False
        return await self.send(pane_id, text, enter=enter, literal=literal, raw=raw)

    async def send_keys(
        self,
        window_id: str,
        text: str,
        enter: bool = True,
        literal: bool = True,
        *,
        raw: bool = False,
    ) -> bool:
        return await self.send(window_id, text, enter=enter, literal=literal, raw=raw)

    async def send_keys_to_pane(
        self,
        pane_id: str,
        text: str,
        *,
        enter: bool = True,
        literal: bool = True,
        window_id: str | None = None,
    ) -> bool:
        return await self.send_to_pane(
            pane_id, text, enter=enter, literal=literal, window_id=window_id
        )

    async def capture_scrollback(
        self, window_id: str, lines: int = 200
    ) -> CaptureResult | None:
        try:
            found = await self._get(window_id)
            if not found:
                return None
            core, record = found
            _, result = await self._rpc(
                "terminal.read",
                {"terminal": record["address"], "lines": max(0, lines)},
                expected_core=core,
            )
            text = result.get("text")
            return (
                CaptureResult(text, result.get("complete") is not True)
                if isinstance(text, str)
                else None
            )
        except OSError:
            return None

    async def capture_pane(self, window_id: str, with_ansi: bool = False) -> str | None:
        del with_ansi  # core returns plain text; do not fabricate ANSI state
        capture = await self.capture_scrollback(window_id, 0)
        return capture.text if capture and not capture.truncated else None

    async def capture_pane_by_id(
        self, pane_id: str, *, with_ansi: bool = False, window_id: str | None = None
    ) -> str | None:
        if window_id is not None and pane_id != window_id:
            return None
        return await self.capture_pane(pane_id, with_ansi)

    async def capture_pane_scrollback(
        self, window_id: str, history: int = 200
    ) -> str | None:
        capture = await self.capture_scrollback(window_id, history)
        return capture.text if capture else None

    async def pane_dims(self, window_id: str) -> PaneDims | None:
        window = await self.find_window_by_id(window_id)
        return PaneDims(window.pane_width, window.pane_height) if window else None

    async def list_panes(self, window_id: str) -> list[PaneInfo]:
        window = await self.find_window_by_id(window_id)
        return (
            [
                PaneInfo(
                    window_id,
                    0,
                    True,
                    window.pane_current_command,
                    window.cwd,
                    window.pane_width,
                    window.pane_height,
                )
            ]
            if window
            else []
        )

    async def foreground(self, window_id: str) -> ForegroundInfo | None:
        try:
            found = await self._get(window_id)
            fg = found[1].get("foreground") if found else None
            if not isinstance(fg, dict) or not isinstance(fg.get("argv"), list):
                return None
            return ForegroundInfo(
                int(fg.get("pid") or 0), 0, fg["argv"], str(fg.get("cwd", ""))
            )
        except OSError, ValueError, TypeError, AttributeError:
            return None

    async def agent_status(self, window_id: str) -> AgentStatus | None:
        try:
            found = await self._get(window_id)
            status = found[1].get("status") if found else None
            if not found or not isinstance(status, dict) or not _provider(found[1]):
                return None
            return AgentStatus(
                str(status.get("state", "unknown")),
                _provider(found[1]),
                str(status.get("msg", "")),
            )
        except OSError:
            return None

    async def kill_window(self, window_id: str) -> bool:
        found = await self._get(window_id)
        if not found:
            return False
        core, record = found
        _, result = await self._rpc(
            "terminal.kill", {"terminal": record["address"]}, expected_core=core
        )
        return result.get("state") == "finished"

    async def rename_window(self, window_id: str, new_name: str) -> bool:
        found = await self._get(window_id)
        if not found:
            return False
        core, record = found
        _, result = await self._rpc(
            "terminal.label",
            {"terminal": record["address"], "labels": {"ccgram.name": new_name}},
            expected_core=core,
        )
        return (result.get("labels") or {}).get("ccgram.name") == new_name

    async def create_window(
        self,
        work_dir: str,
        window_name: str | None = None,
        start_agent: bool = True,
        agent_args: str = "",
        launch_command: str | None = None,
        *,
        workspace_id: str | None = None,
    ) -> tuple[bool, str, str, str]:
        if workspace_id or not start_agent or not launch_command:
            return (
                False,
                "herdr-core requires an agent command and has no workspaces",
                "",
                "",
            )
        path = Path(work_dir).expanduser().resolve()
        if not path.is_dir():
            return False, "Working directory does not exist", "", ""
        argv = shlex.split(launch_command) + shlex.split(agent_args)
        if not _provider({"foreground": {"argv": argv}}):
            return False, "Only recognized local agent commands are supported", "", ""
        core, record = await self._rpc(
            "terminal.run",
            {
                "argv": argv,
                "cwd": str(path),
                "name": window_name,
                "no_parent": True,
                "no_notify": True,
                "keep": False,
                "wait": False,
                "env": {
                    key: os.environ[key] for key in ("CCGRAM_DIR",) if key in os.environ
                },
            },
            timeout=_SEND_TIMEOUT,
        )
        target = _target(core, record.get("address"))
        if not target or record.get("state") != "live":
            return (
                False,
                "herdr-core did not confirm agent creation; inspect before retrying",
                "",
                "",
            )
        return True, "", _label(record), target

    async def create_topic_target(
        self,
        work_dir: str,
        *,
        launch_command: str | None,
        workspace_id: str | None,
        window_name: str | None = None,
        agent_args: str = "",
    ) -> TopicTargetResult:
        ok, message, label, target = await self.create_window(
            work_dir,
            window_name,
            agent_args=agent_args,
            launch_command=launch_command,
            workspace_id=workspace_id,
        )
        if not ok:
            raise OSError(message)
        return TopicTargetResult(target, label, target, target)

    async def get_pane_title(self, window_id: str) -> str:
        found = await self._get(window_id)
        return str(found[1].get("title", "")) if found else ""

    async def stamp_pane_title(self, window_id: str, provider_name: str) -> None:
        del window_id, provider_name  # foreground facts remain authoritative

    async def list_workspaces(self) -> list[WorkspaceRef]:
        return []

    async def split_window(self, window_id: str) -> str | None:
        del window_id
        return None

    async def create_worktree_window(
        self,
        repo_path: str,
        worktree_path: str,
        branch: str,
        *,
        window_name: str | None = None,
        launch_command: str | None = None,
    ) -> tuple[bool, str, str, str]:
        del repo_path, worktree_path, branch, window_name, launch_command
        return False, "Native worktrees are unsupported", "", ""

    async def set_topic_mark(
        self,
        window_id: str,
        marked: bool,
        *,
        owner: str | None = None,
        write_guard: TopicMarkWriteGuard | None = None,
    ) -> bool:
        del window_id, marked, owner, write_guard
        return False

    async def topic_mark_endpoint_scope(self) -> str | None:
        return None

    async def recover_topic_mark_write(
        self, witness: TopicMarkWriteWitness
    ) -> bool | None:
        del witness
        return None

    async def watch_events(
        self, window_ids: Sequence[str]
    ) -> AsyncGenerator[MuxEvent, None]:
        del window_ids
        return
        yield  # polling owns v1 status, hooks/transcripts own replies
