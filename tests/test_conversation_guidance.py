"""Mid-session guidance for both OpenAI adapters (mock WS server, no keys).

Wire shapes follow the official documentation: Realtime ``session.update`` replaces only the
fields present and reports the offending client event in ``error.event_id``; GPT-Live
``session.instructions.append`` takes plain-string ``content`` with ``delegation_id: null``
and reports it in ``error.client_event_id``. Real provider behaviour is not verified here.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
import websockets

from kaiwen_gateway.adapters.openai_gpt_live import (
    OpenAIGPTLiveConfig,
    OpenAIGPTLiveMediaAdapter,
)
from kaiwen_gateway.adapters.openai_realtime import (
    OpenAIRealtimeConfig,
    OpenAIRealtimeMediaAdapter,
)
from kaiwen_gateway.modules.voice import (
    MAX_GUIDANCE_CHARS,
    AudioFormat,
    AudioFrame,
    ConversationGuidancePort,
    MediaPortClosedError,
    ProviderErrorEvent,
)


@asynccontextmanager
async def _server(received: list[dict[str, Any]], *, reject: str | None) -> AsyncIterator[str]:
    """Record client events; optionally answer guidance with an error naming it."""

    async def handler(ws: Any) -> None:
        async for raw in ws:
            event = json.loads(raw)
            received.append(event)
            if event["type"] == "session.start":
                await ws.send(json.dumps({"type": "session.started", "session": {"id": "s"}}))
            if str(event.get("event_id", "")).startswith("kg_gdn_") and reject is not None:
                error = {"type": "invalid_request_error", "code": "x", "message": "no"}
                error[reject] = event["event_id"]
                await ws.send(json.dumps({"type": "error", "error": error}))

    server = await websockets.serve(handler, "127.0.0.1", 0)
    port = next(iter(server.sockets)).getsockname()[1]
    try:
        yield f"ws://127.0.0.1:{port}/v1/x"
    finally:
        server.close()
        await server.wait_closed()


def _frame() -> AudioFrame:
    return AudioFrame(
        payload=b"\x01\x00" * 320,
        format=AudioFormat.PCM16LE,
        sample_rate=16000,
        channels=1,
        sequence=0,
        timestamp_ms=0.0,
    )


async def _until(predicate: Any) -> None:
    async def poll() -> None:
        while not predicate():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), timeout=3.0)


def _realtime(url: str, instructions: str | None = "BASE") -> OpenAIRealtimeMediaAdapter:
    config = OpenAIRealtimeConfig(
        api_key="sk-test",
        endpoint_url=url,
        instructions=instructions,
        enable_semantic_events=True,
    )
    return OpenAIRealtimeMediaAdapter(call_id="c", tenant_id="t", config=config)


def _live(url: str) -> OpenAIGPTLiveMediaAdapter:
    config = OpenAIGPTLiveConfig(api_key="sk-test", endpoint_url=url, enable_semantic_events=True)
    return OpenAIGPTLiveMediaAdapter(call_id="c", tenant_id="t", config=config)


def _updates(received: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [e for e in received if str(e.get("event_id", "")).startswith("kg_gdn_")]


def test_both_adapters_declare_the_port_and_their_mode() -> None:
    async def run() -> None:
        realtime = _realtime("ws://127.0.0.1:1/v1/x")
        live = _live("ws://127.0.0.1:1/v1/x")
        assert isinstance(realtime, ConversationGuidancePort)
        assert isinstance(live, ConversationGuidancePort)
        assert (realtime.guidance_mode, live.guidance_mode) == ("replace", "append")
        for adapter in (realtime, live):
            with pytest.raises(MediaPortClosedError):
                await adapter.set_guidance("Calm.", reset_note="Neutral.")
            with pytest.raises(ValueError):
                await adapter.set_guidance("   ", reset_note="Neutral.")
            with pytest.raises(ValueError):
                await adapter.set_guidance("x" * (MAX_GUIDANCE_CHARS + 1))
            await adapter.close()
        with pytest.raises(ValueError):
            await live.set_guidance(None)

    asyncio.run(run())


@pytest.mark.parametrize(("base", "restored"), [("BASE", "BASE"), (None, "")])
def test_realtime_replaces_and_restores_instructions(base: str | None, restored: str) -> None:
    async def run() -> None:
        received: list[dict[str, Any]] = []
        async with _server(received, reject=None) as url:
            adapter = _realtime(url, base)
            await adapter.send_frame(_frame())
            await adapter.set_guidance("Calm.")
            await adapter.set_guidance(None)
            await _until(lambda: len(_updates(received)) == 2)
            await adapter.close()
        first, second = _updates(received)
        assert first["type"] == second["type"] == "session.update"
        assert first["session"] == {
            "type": "realtime",
            "instructions": f"{base}\n\nCalm." if base else "Calm.",
        }
        assert second["session"] == {"type": "realtime", "instructions": restored}
        assert first["event_id"] != second["event_id"]

    asyncio.run(run())


def test_gpt_live_appends_guidance_and_a_reset_note() -> None:
    async def run() -> None:
        received: list[dict[str, Any]] = []
        async with _server(received, reject=None) as url:
            adapter = _live(url)
            await adapter.send_frame(_frame())
            await _until(lambda: any(e["type"] == "session.input_audio.append" for e in received))
            await adapter.set_guidance("Calm.")
            await adapter.set_guidance(None, reset_note="Neutral again.")
            await _until(lambda: len(_updates(received)) == 2)
            await adapter.close()
        first, second = _updates(received)
        assert [e["type"] for e in (first, second)] == ["session.instructions.append"] * 2
        assert (first["content"], second["content"]) == ("Calm.", "Neutral again.")
        assert first["delegation_id"] is None

    asyncio.run(run())


@pytest.mark.parametrize(("make", "field"), [(_realtime, "event_id"), (_live, "client_event_id")])
def test_a_rejected_guidance_does_not_end_the_session(make: Any, field: str) -> None:
    async def run() -> None:
        received: list[dict[str, Any]] = []
        async with _server(received, reject=field) as url:
            adapter = make(url)
            await adapter.send_frame(_frame())
            await _until(lambda: len(received) >= 2)
            await adapter.set_guidance("Calm.")

            async def next_error() -> ProviderErrorEvent:
                while True:
                    event = await adapter.receive_semantic_event()
                    assert event is not None
                    if isinstance(event, ProviderErrorEvent):
                        return event

            error = await asyncio.wait_for(next_error(), timeout=3.0)
            assert (error.code, error.fatal) == ("guidance_rejected", False)
            assert not adapter.is_closed
            await adapter.send_frame(_frame())
            await adapter.close()

    asyncio.run(run())
