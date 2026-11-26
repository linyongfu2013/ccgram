"""Native draft waiting must fit inside the shared action deadline."""

import asyncio
from dataclasses import replace
from uuid import uuid4

from ccgram.session_protocol.models import Action


async def test_native_input_wait_survives_default_deadline_and_is_not_replayed(
    service, backend, monkeypatch
):
    backend.target = replace(backend.target, input_timeout_seconds=100.0)
    native_send = backend.send_text
    timeout = asyncio.timeout

    # Scale time, not the behavior: a 0.15s send exceeds default 0.10s,
    # but fits the backend's advertised 1s budget.
    monkeypatch.setattr(asyncio, "timeout", lambda seconds: timeout(seconds / 100))

    async def draft_wait(*args, **kwargs):
        await asyncio.sleep(0.15)
        return await native_send(*args, **kwargs)

    monkeypatch.setattr(backend, "send_text", draft_wait)
    session = (await service.list_sessions())[0]
    action = Action(str(uuid4()), 1, "message.send", {"text": "hello"})
    result = await service.execute(session.id, action)
    assert result[0].outcome == "sent"
    assert await service.execute(session.id, action) == result
    assert backend.sent == [("text", "hello", True)]


async def test_native_submit_only_backend_rejects_paste_before_dispatch(
    service, backend
):
    backend.target = replace(backend.target, supports_paste_without_submit=False)
    session = (await service.list_sessions())[0]
    assert "terminal.paste" not in session.capabilities
    action = Action(str(uuid4()), 1, "terminal.paste", {"text": "not a submission"})
    result, status = await service.execute(session.id, action)
    assert status == 422 and result.outcome == "rejected"
    assert backend.sent == []
