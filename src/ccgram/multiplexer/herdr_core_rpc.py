"""Bounded, one-shot JSON-RPC through the local herdr-core connector.

Every connection handshakes before dispatch; expected_core prevents a changed
endpoint from accepting an old terminal address. Never retry a mutation: EOF,
timeout or cancellation after writing does not prove that input was not delivered.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import uuid
from collections.abc import Mapping, Sequence

MAX_FRAME_BYTES = 16 * 1024 * 1024
CORE_ID = re.compile(r"[0-9a-f]{32}")


class CoreRPCError(OSError):
    """Unavailable, incompatible or invalid peer (delivery may be uncertain)."""

    def __init__(self, message: str, kind: str = "") -> None:
        super().__init__(message)
        self.kind = kind


async def _exchange(
    process: asyncio.subprocess.Process, method: str, params: Mapping[str, object]
) -> dict:
    assert process.stdin is not None and process.stdout is not None
    request_id = uuid.uuid4().hex
    line = (
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": request_id,
                "method": method,
                "params": dict(params),
            },
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
        + b"\n"
    )
    if len(line) > MAX_FRAME_BYTES:
        raise CoreRPCError("herdr-core request too large")
    process.stdin.write(line)
    await process.stdin.drain()
    try:
        raw = await process.stdout.readline()
        reply = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise CoreRPCError("Invalid herdr-core reply") from exc
    if (
        not isinstance(reply, dict)
        or reply.get("id") != request_id
        or reply.get("jsonrpc") != "2.0"
    ):
        raise CoreRPCError("Uncorrelated herdr-core reply")
    if "error" in reply:
        error = reply["error"]
        if not isinstance(error, dict):
            raise CoreRPCError("Invalid herdr-core error")
        data = error.get("data")
        kind = data.get("kind", "") if isinstance(data, dict) else ""
        raise CoreRPCError(
            str(error.get("message", "herdr-core refused request")), str(kind)
        )
    result = reply.get("result")
    if not isinstance(result, dict):
        raise CoreRPCError("herdr-core result must be an object")
    return result


async def request(
    method: str,
    params: Mapping[str, object],
    *,
    expected_core: str | None = None,
    timeout: float = 10.0,
    command: Sequence[str] | None = None,
) -> tuple[str, dict]:
    """Return (core identity, result). Uses the local CLI, never an SSH command."""
    process = None
    try:
        async with asyncio.timeout(timeout):
            process = await asyncio.create_subprocess_exec(
                *(command or ("herdr-core", "connect")),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                limit=MAX_FRAME_BYTES,
                env=dict(os.environ),
            )
            hello = await _exchange(process, "hello", {"generation": 1})
            core = hello.get("core")
            core_id = core.get("id") if isinstance(core, dict) else None
            if not isinstance(core_id, str) or not CORE_ID.fullmatch(core_id):
                raise CoreRPCError("Invalid herdr-core identity")
            if expected_core is not None and core_id != expected_core:
                raise CoreRPCError("herdr-core identity changed")
            if hello.get("generation") != 1 or method not in hello.get("methods", []):
                raise CoreRPCError("Unsupported herdr-core protocol or method")
            result = (
                hello if method == "hello" else await _exchange(process, method, params)
            )
            return core_id, result
    finally:
        if process is not None:
            # Reap only our connector. Never signal the core or an agent.
            if process.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
            await process.wait()


def request_sync(
    method: str,
    params: Mapping[str, object],
    *,
    expected_core: str | None = None,
) -> tuple[str, dict]:
    """Hook processes have no event loop; share the exact wire validation."""
    return asyncio.run(request(method, params, expected_core=expected_core))
