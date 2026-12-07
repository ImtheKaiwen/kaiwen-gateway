"""OpenAI Realtime media adapter implementing AIRealtimeMediaPort and InterruptibleAIPort."""

from __future__ import annotations

import asyncio
import base64
import binascii
import time
from collections.abc import Callable
from typing import Any, Literal

from kaiwen_gateway.adapters.openai_realtime.audio import (
    GATEWAY_FRAME_DURATION_MS,
    OutboundFramePacker,
    PCM16Resampler16kTo24k,
    PCM16Resampler24kTo16k,
    validate_inbound_frame,
)
from kaiwen_gateway.adapters.openai_realtime.config import (
    OpenAIRealtimeConfig,
    OpenAIRealtimeError,
    sanitize_provider_message,
)
from kaiwen_gateway.adapters.openai_realtime.transport import (
    OpenAIRealtimeTransport,
    OpenAIRealtimeTransportConnector,
    connect_openai_realtime_websocket,
)
from kaiwen_gateway.modules.voice.domain import (
    AudioFrame,
    MediaBackpressureOverflowError,
    MediaPortClosedError,
    MediaPortError,
)
from kaiwen_gateway.modules.voice.ports import InterruptionCapabilities
from kaiwen_gateway.modules.voice.semantic import (
    MAX_TOOL_ARGUMENTS_BYTES,
    MAX_TRANSCRIPT_TEXT_CHARS,
    BoundedSemanticEventChannel,
    GuidanceMode,
    ProviderErrorEvent,
    ResponseLifecycleEvent,
    SemanticCapabilities,
    SemanticEvent,
    SessionLifecycleEvent,
    StaleToolCallError,
    ToolCallCancelled,
    ToolCallRequested,
    ToolCallTracker,
    ToolResult,
    TranscriptEvent,
    UnsupportedSemanticCapabilityError,
    validate_guidance,
)

# Prefix of the event_id on guidance updates, so a rejection is recognised.
_GUIDANCE_PREFIX = "kg_gdn_"


class _EOFSentinel:
    pass


class _ErrorSentinel:
    def __init__(self, error: Exception) -> None:
        self.error = error


_EOF = _EOFSentinel()


def _drain_queue_nowait(queue: asyncio.Queue[Any]) -> None:
    while not queue.empty():
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            break


_MAX_RESPONSE_TURN_HISTORY = 64
_RESPONSE_PHASES: dict[str, Literal["completed", "cancelled", "failed", "incomplete"]] = {
    "completed": "completed",
    "cancelled": "cancelled",
    "failed": "failed",
    "incomplete": "incomplete",
}


class OpenAIRealtimeMediaAdapter:
    """Per-call OpenAI Realtime WebSocket adapter for Kaiwen Gateway.

    Implements both ``AIRealtimeMediaPort`` and ``InterruptibleAIPort``.

    Lifecycle:
    - ``__init__`` is strictly synchronous with zero network I/O.
    - Connection and GA ``session.update`` happen lazily on first ``send_frame``
      or ``receive_frame`` under ``_init_lock``, bounded by ``connect_timeout_seconds``.
    - ``close()`` is idempotent and cancels/joins all adapter-owned background tasks.
    """

    def __init__(
        self,
        *,
        call_id: str,
        tenant_id: str,
        config: OpenAIRealtimeConfig,
        queue_capacity: int | None = None,
        backpressure_timeout: float | None = None,
        transport_connector: OpenAIRealtimeTransportConnector | None = None,
    ) -> None:
        if not call_id or not call_id.strip():
            raise ValueError("call_id must be a non-empty string")
        if not tenant_id or not tenant_id.strip():
            raise ValueError("tenant_id must be a non-empty string")
        if queue_capacity is not None and queue_capacity <= 0:
            raise ValueError("queue_capacity must be > 0")
        if backpressure_timeout is not None and backpressure_timeout <= 0:
            raise ValueError("backpressure_timeout must be > 0")

        self._call_id = call_id
        self._tenant_id = tenant_id
        self._config = config
        self._connector: OpenAIRealtimeTransportConnector = (
            transport_connector or connect_openai_realtime_websocket
        )

        inbound_cap = (
            queue_capacity if queue_capacity is not None else config.inbound_queue_capacity
        )
        outbound_cap = (
            queue_capacity if queue_capacity is not None else config.outbound_queue_capacity
        )
        self._backpressure_timeout = (
            backpressure_timeout
            if backpressure_timeout is not None
            else config.backpressure_timeout_seconds
        )

        self._inbound_queue: asyncio.Queue[AudioFrame] = asyncio.Queue(maxsize=inbound_cap)
        self._outbound_queue: asyncio.Queue[AudioFrame | _EOFSentinel | _ErrorSentinel] = (
            asyncio.Queue(maxsize=outbound_cap)
        )

        self._resampler_in = PCM16Resampler16kTo24k()
        self._resampler_out = PCM16Resampler24kTo16k()
        self._packer = OutboundFramePacker()

        self._init_lock = asyncio.Lock()
        self._cancel_lock = asyncio.Lock()
        self._transport: OpenAIRealtimeTransport | None = None
        self._sender_task: asyncio.Task[None] | None = None
        self._receiver_task: asyncio.Task[None] | None = None

        self._closed = False
        self._closed_event = asyncio.Event()
        self._close_task: asyncio.Task[None] | None = None
        self._transport_close_task: asyncio.Task[None] | None = None
        self._eof_reached = False
        self._eof_delivered = False
        self._terminal_error: Exception | None = None

        self._fenced_turn_id = 0
        self._current_turn_id = 1
        self._committed_turn_id = 1
        self._turn_transition_event = asyncio.Event()
        self._turn_transition_event.set()
        self._active_response_id: str | None = None
        self._pending_cancel_acks = 0
        self._pending_cancel_boundaries = 0
        self._response_turn_map: dict[str, int] = {}
        self._delivered_outbound_seq = 0

        # Semantic side channel: opt-in, published without awaiting (never stalls audio).
        self._semantic: BoundedSemanticEventChannel | None = (
            BoundedSemanticEventChannel(config.semantic_queue_capacity)
            if config.enable_semantic_events
            else None
        )
        self._tool_calls = ToolCallTracker()
        self._guidance_seq = 0
        self._session_ready_emitted = False
        self._semantic_closed = False
        self._rejected_tool_calls = 0
        self._last_provider_error_code: str | None = None

    @property
    def call_id(self) -> str:
        """Return the call ID bound to this adapter instance."""
        return self._call_id

    @property
    def tenant_id(self) -> str:
        """Return the tenant ID bound to this adapter instance."""
        return self._tenant_id

    @property
    def is_closed(self) -> bool:
        """Return True if this adapter has been closed or terminated by an error."""
        return self._closed

    @property
    def buffered_frame_count(self) -> int:
        """Return the number of currently buffered frames (0 when closed)."""
        if self._closed:
            return 0
        return max(self._outbound_queue.qsize(), self._inbound_queue.qsize())

    @property
    def interruption_capabilities(self) -> InterruptionCapabilities:
        """Declare verified interruption capabilities for OpenAI Realtime WebSocket."""
        return InterruptionCapabilities(
            can_cancel_future_generation=True,
            can_discard_local_output=True,
            can_cancel_transport_pending=False,
            can_clear_provider_playback=False,
            can_observe_playback_acks=False,
            cannot_confirm_playback=True,
        )

    @property
    def semantic_capabilities(self) -> SemanticCapabilities:
        """Declare semantic capabilities mapped from the OpenAI Realtime GA contract."""
        if self._semantic is None:
            return SemanticCapabilities()
        has_tools = bool(self._config.tools)
        has_input_transcript = self._config.input_transcription_model is not None
        return SemanticCapabilities(
            tool_calls=has_tools,
            tool_result_continuation=has_tools,
            tool_call_cancellation=has_tools,
            input_transcript_delta=has_input_transcript,
            input_transcript_final=has_input_transcript,
            output_transcript_delta=True,
            output_transcript_final=True,
            response_lifecycle=True,
            session_lifecycle=True,
        )

    @property
    def semantic_dropped_count(self) -> int:
        """Number of droppable semantic events discarded under consumer backpressure."""
        return self._semantic.dropped_count if self._semantic is not None else 0

    @property
    def rejected_tool_call_count(self) -> int:
        """Tool calls not surfaced (duplicate, oversized, malformed or over the pending limit)."""
        return self._rejected_tool_calls

    async def receive_semantic_event(self) -> SemanticEvent | None:
        """Return the next semantic event, or None once the channel has ended."""
        if self._semantic is None:
            raise UnsupportedSemanticCapabilityError(
                "semantic events are disabled (enable_semantic_events=False)"
            )
        return await self._semantic.receive()

    @property
    def guidance_mode(self) -> GuidanceMode:
        """``session.update`` replaces ``instructions`` as a whole."""
        return "replace"

    async def set_guidance(self, guidance: str | None, *, reset_note: str | None = None) -> None:
        """Send ``session.update`` with the base instructions followed by ``guidance``.

        ``None`` restores the base instructions (an empty string clears them when the
        session had none). ``reset_note`` is not needed for replacement and is ignored.
        """
        text = None if guidance is None else validate_guidance(guidance)
        instructions = "\n\n".join(p for p in (self._config.instructions, text) if p)
        self._raise_if_closed()
        async with self._cancel_lock:
            self._raise_if_closed()
            transport = self._transport
            if transport is None:
                raise MediaPortClosedError("OpenAI Realtime transport is not connected")
            self._guidance_seq += 1
            try:
                await asyncio.wait_for(
                    transport.send_json(
                        {
                            "type": "session.update",
                            "event_id": f"{_GUIDANCE_PREFIX}{self._guidance_seq}",
                            "session": {"type": "realtime", "instructions": instructions},
                        }
                    ),
                    timeout=self._config.cancel_timeout_seconds,
                )
            except TimeoutError as exc:
                raise OpenAIRealtimeError("Timed out sending guidance") from exc

    async def submit_tool_result(self, result: ToolResult) -> None:
        """Send ``function_call_output`` for a pending call, then ``response.create``."""
        if self._semantic is None or not self._config.tools:
            raise UnsupportedSemanticCapabilityError("tool results are not enabled")
        self._raise_if_closed()
        async with self._cancel_lock:
            self._raise_if_closed()
            transport = self._transport
            if transport is None:
                raise MediaPortClosedError("OpenAI Realtime transport is not connected")
            turn_id = self._tool_calls.claim_for_result(result.call_id)
            if turn_id <= self._fenced_turn_id:
                raise StaleToolCallError("tool call belongs to an interrupted turn")
            try:
                await asyncio.wait_for(
                    transport.send_json(
                        {
                            "type": "conversation.item.create",
                            "item": {
                                "type": "function_call_output",
                                "call_id": result.call_id,
                                "output": result.output,
                            },
                        }
                    ),
                    timeout=self._config.cancel_timeout_seconds,
                )
                await asyncio.wait_for(
                    transport.send_json({"type": "response.create"}),
                    timeout=self._config.cancel_timeout_seconds,
                )
            except TimeoutError as exc:
                raise OpenAIRealtimeError("Timed out submitting tool result") from exc

    def _emit_semantic(self, event: SemanticEvent) -> None:
        if self._semantic is not None and not self._semantic_closed:
            self._semantic.publish(event)

    def _next_seq(self) -> int:
        return self._semantic.next_sequence() if self._semantic is not None else 0

    def _emit_tool_cancel(
        self, call_id: str, turn_id: int, reason: Literal["turn_interrupted", "session_closed"]
    ) -> None:
        self._emit_semantic(
            ToolCallCancelled(
                sequence=self._next_seq(), turn_id=turn_id, call_id=call_id, reason=reason
            )
        )

    def _close_semantic(self, reason: str, error: Exception | None = None) -> None:
        """Cancel pending tool calls and end the semantic channel exactly once."""
        if self._semantic is None or self._semantic_closed:
            return
        for cid, turn in self._tool_calls.cancel_all():
            self._emit_tool_cancel(cid, turn, "session_closed")
        if error is not None:
            self._emit_semantic(
                ProviderErrorEvent(
                    sequence=self._next_seq(),
                    turn_id=self._current_turn_id,
                    code=self._last_provider_error_code or "upstream_failure",
                    message=sanitize_provider_message(str(error), self._config.api_key)[:300],
                    fatal=True,
                )
            )
        self._emit_semantic(
            SessionLifecycleEvent(
                sequence=self._next_seq(),
                turn_id=self._current_turn_id,
                phase="closed",
                reason=reason,
            )
        )
        self._semantic_closed = True
        self._semantic.close()

    def _turn_for_response(self, resp_id: object) -> int:
        if isinstance(resp_id, str) and resp_id in self._response_turn_map:
            return self._response_turn_map[resp_id]
        if self._pending_cancel_boundaries > 0:
            return self._fenced_turn_id
        return self._current_turn_id

    def _surface_tool_call(
        self, *, call_id: object, name: object, arguments: object, resp_id: object
    ) -> None:
        if self._semantic is None or not self._config.tools:
            return
        if not isinstance(call_id, str) or not call_id or len(call_id) > 128:
            self._rejected_tool_calls += 1
            return
        if not isinstance(name, str) or not name or not isinstance(arguments, str):
            self._rejected_tool_calls += 1
            return
        if len(arguments.encode("utf-8")) > MAX_TOOL_ARGUMENTS_BYTES:
            self._rejected_tool_calls += 1
            return
        turn_id = self._turn_for_response(resp_id)
        if turn_id <= self._fenced_turn_id:
            return  # belongs to an interrupted turn: never surfaced
        if self._tool_calls.turn_of(call_id) is not None:
            return  # same call reported again by a later event (arguments.done / item.done)
        if not self._tool_calls.register(call_id, turn_id):
            self._rejected_tool_calls += 1  # replay of a settled call or pending limit
            return
        self._emit_semantic(
            ToolCallRequested(
                sequence=self._next_seq(),
                turn_id=turn_id,
                call_id=call_id,
                name=name[:64],
                arguments_json=arguments,
            )
        )

    def _handle_semantic_event(self, event_type: str, event: dict[str, Any]) -> None:
        """Map OpenAI Realtime GA semantic server events to provider-neutral events."""
        if self._semantic is None:
            return
        if event_type == "session.updated":
            if not self._session_ready_emitted:
                self._session_ready_emitted = True
                self._emit_semantic(
                    SessionLifecycleEvent(
                        sequence=self._next_seq(), turn_id=self._current_turn_id, phase="ready"
                    )
                )
            return
        if event_type == "response.function_call_arguments.done":
            self._surface_tool_call(
                call_id=event.get("call_id"),
                name=event.get("name"),
                arguments=event.get("arguments"),
                resp_id=event.get("response_id"),
            )
            return
        if event_type == "response.output_item.done":
            item = event.get("item")
            if (
                isinstance(item, dict)
                and item.get("type") == "function_call"
                and item.get("status") in (None, "completed")
            ):
                self._surface_tool_call(
                    call_id=item.get("call_id"),
                    name=item.get("name"),
                    arguments=item.get("arguments"),
                    resp_id=event.get("response_id"),
                )
            return
        if event_type in {
            "response.output_audio_transcript.delta",
            "response.output_audio_transcript.done",
        }:
            final = event_type.endswith(".done")
            text = event.get("transcript" if final else "delta")
            if not isinstance(text, str):
                return
            turn_id = self._turn_for_response(event.get("response_id"))
            if turn_id <= self._fenced_turn_id:
                return
            item_id = event.get("item_id")
            self._emit_semantic(
                TranscriptEvent(
                    sequence=self._next_seq(),
                    turn_id=turn_id,
                    role="assistant",
                    text=text[:MAX_TRANSCRIPT_TEXT_CHARS],
                    is_final=final,
                    segment_id=item_id[:128] if isinstance(item_id, str) else None,
                )
            )
            return
        if event_type in {
            "conversation.item.input_audio_transcription.delta",
            "conversation.item.input_audio_transcription.completed",
        }:
            if self._config.input_transcription_model is None:
                return
            final = event_type.endswith(".completed")
            text = event.get("transcript" if final else "delta")
            if not isinstance(text, str):
                return
            item_id = event.get("item_id")
            self._emit_semantic(
                TranscriptEvent(
                    sequence=self._next_seq(),
                    turn_id=self._current_turn_id,
                    role="user",
                    text=text[:MAX_TRANSCRIPT_TEXT_CHARS],
                    is_final=final,
                    segment_id=item_id[:128] if isinstance(item_id, str) else None,
                )
            )
            return

    def trigger_upstream_failure(self, error: Exception | None = None) -> None:
        """Inject a simulated upstream transport failure for deterministic testing."""
        err = error or OpenAIRealtimeError("Simulated upstream transport failure")
        self._fail_sync(err)

    def _fail_sync(self, error: Exception) -> None:
        """Transition adapter synchronously to terminal closed state on upstream failure."""
        if self._terminal_error is None:
            self._terminal_error = error
        self._closed = True
        self._closed_event.set()
        self._turn_transition_event.set()
        self._close_semantic("upstream_failure", error)
        _drain_queue_nowait(self._inbound_queue)
        _drain_queue_nowait(self._outbound_queue)
        self._response_turn_map.clear()
        current = asyncio.current_task()
        for task in (self._sender_task, self._receiver_task):
            if task is not None and task is not current and not task.done():
                task.cancel()
        try:
            self._outbound_queue.put_nowait(_ErrorSentinel(error))
        except asyncio.QueueFull:
            pass

    def _raise_if_closed(self) -> None:
        if self._closed:
            if self._terminal_error is not None:
                raise self._terminal_error
            raise MediaPortClosedError("OpenAIRealtimeMediaAdapter is closed")

    async def _ensure_connected(self) -> OpenAIRealtimeTransport:
        self._raise_if_closed()
        if self._transport is not None:
            return self._transport

        async with self._init_lock:
            self._raise_if_closed()
            existing: OpenAIRealtimeTransport | None = self._transport
            if existing is not None:
                return existing

            transport: OpenAIRealtimeTransport | None = None
            try:
                transport = await asyncio.wait_for(
                    self._connector(self._config),
                    timeout=self._config.connect_timeout_seconds,
                )
                try:
                    self._raise_if_closed()
                    session_update = self._config.build_session_update_event()
                    await asyncio.wait_for(
                        transport.send_json(session_update),
                        timeout=self._config.connect_timeout_seconds,
                    )
                    self._raise_if_closed()
                except MediaPortClosedError:
                    await self._close_transport_bounded(transport)
                    raise
            except asyncio.CancelledError:
                if transport is not None:
                    await self._close_transport_bounded(transport)
                self._closed = True
                raise
            except MediaPortClosedError:
                self._closed = True
                raise
            except Exception as exc:
                if transport is not None:
                    await self._close_transport_bounded(transport)
                self._closed = True
                wrapped = (
                    exc
                    if isinstance(exc, MediaPortError)
                    else OpenAIRealtimeError(
                        sanitize_provider_message(
                            f"OpenAI Realtime initialization failed: {exc}",
                            self._config.api_key,
                        )
                    )
                )
                self._terminal_error = wrapped
                if wrapped is exc:
                    raise
                raise wrapped from None

            self._transport = transport
            self._sender_task = asyncio.create_task(
                self._sender_loop(transport),
                name=f"openai-rt-sender-{self._call_id}",
            )
            self._receiver_task = asyncio.create_task(
                self._receiver_loop(transport),
                name=f"openai-rt-receiver-{self._call_id}",
            )
            return transport

    async def _close_transport_bounded(self, transport: OpenAIRealtimeTransport) -> None:
        if self._transport_close_task is None:
            self._transport_close_task = asyncio.create_task(
                asyncio.wait_for(
                    transport.close(),
                    timeout=self._config.close_timeout_seconds,
                )
            )
        try:
            await asyncio.shield(self._transport_close_task)
        except Exception:
            pass

    async def _sender_loop(self, transport: OpenAIRealtimeTransport) -> None:
        try:
            while not self._closed:
                frame = await self._inbound_queue.get()
                pcm_24k = self._resampler_in.resample(frame.payload)
                if not pcm_24k:
                    continue
                encoded = base64.b64encode(pcm_24k).decode("ascii")
                await transport.send_json(
                    {
                        "type": "input_audio_buffer.append",
                        "audio": encoded,
                    }
                )
        except asyncio.CancelledError:
            return
        except Exception as exc:
            err = (
                exc
                if isinstance(exc, MediaPortError)
                else OpenAIRealtimeError(
                    sanitize_provider_message(
                        f"OpenAI Realtime send loop failed: {exc}", self._config.api_key
                    )
                )
            )
            self._fail_sync(err)
            await self._close_transport_bounded(transport)

    async def _put_outbound_bounded(self, item: AudioFrame | _EOFSentinel | _ErrorSentinel) -> None:
        try:
            await asyncio.wait_for(
                self._outbound_queue.put(item),
                timeout=self._backpressure_timeout,
            )
        except TimeoutError as exc:
            raise MediaBackpressureOverflowError(
                "OpenAI Realtime outbound audio queue saturated by slow consumer"
            ) from exc

    async def _receiver_loop(self, transport: OpenAIRealtimeTransport) -> None:
        try:
            while not self._closed and not self._eof_reached:
                event = await transport.receive_json()
                if event is None or self._eof_reached:
                    if not self._eof_reached:
                        await self._handle_clean_eof()
                    return
                await self._handle_server_event(event)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            err = (
                exc
                if isinstance(exc, (MediaPortError, MediaBackpressureOverflowError))
                else OpenAIRealtimeError(
                    sanitize_provider_message(
                        f"OpenAI Realtime receive loop failed: {exc}", self._config.api_key
                    )
                )
            )
            self._fail_sync(err)
            await self._close_transport_bounded(transport)

    def _record_response_turn(self, resp_id: str, turn_id: int) -> int:
        """Record ``resp_id -> turn_id`` within a bounded FIFO history."""
        self._response_turn_map[resp_id] = turn_id
        while len(self._response_turn_map) > _MAX_RESPONSE_TURN_HISTORY:
            oldest_key = next(iter(self._response_turn_map))
            del self._response_turn_map[oldest_key]
        return turn_id

    async def _handle_clean_eof(self) -> None:
        if self._active_response_id is not None:
            turn_id = self._response_turn_map.get(self._active_response_id, self._current_turn_id)
            if turn_id > self._fenced_turn_id:
                tail = self._packer.flush_partial(turn_id=turn_id)
                if tail is not None:
                    await self._put_outbound_bounded(tail)
        self._eof_reached = True
        self._close_semantic("provider_closed")
        try:
            self._outbound_queue.put_nowait(_EOF)
        except asyncio.QueueFull:
            pass

    async def _handle_server_event(self, event: dict[str, Any]) -> None:
        event_type = event.get("type")
        if not isinstance(event_type, str) or not event_type:
            raise OpenAIRealtimeError("OpenAI Realtime event missing valid 'type' field")

        if event_type == "error":
            err_obj = event.get("error")
            if isinstance(err_obj, dict):
                code = err_obj.get("code") or err_obj.get("type") or "provider_error"
                if code == "response_cancel_not_active" and self._pending_cancel_acks > 0:
                    self._pending_cancel_acks -= 1
                    if self._pending_cancel_boundaries > 0:
                        self._pending_cancel_boundaries -= 1
                    return
                msg = str(err_obj.get("message") or "OpenAI Realtime error")
                safe_msg = sanitize_provider_message(msg, self._config.api_key)
                # A rejected guidance update leaves the conversation usable.
                if str(err_obj.get("event_id") or "").startswith(_GUIDANCE_PREFIX):
                    self._emit_semantic(
                        ProviderErrorEvent(
                            sequence=self._next_seq(),
                            turn_id=self._current_turn_id,
                            code="guidance_rejected",
                            message=f"{str(code)[:64]}: {safe_msg}"[:300],
                            fatal=False,
                        )
                    )
                    return
                self._last_provider_error_code = str(code)[:64]
                raise OpenAIRealtimeError(f"OpenAI Realtime error ({code}): {safe_msg}")
            raise OpenAIRealtimeError("OpenAI Realtime returned an error event")

        if event_type == "response.created":
            resp = event.get("response")
            if isinstance(resp, dict):
                resp_id = resp.get("id")
                if isinstance(resp_id, str) and resp_id:
                    self._active_response_id = resp_id
                    if self._pending_cancel_boundaries > 0:
                        turn = self._record_response_turn(resp_id, self._fenced_turn_id)
                    else:
                        turn = self._record_response_turn(resp_id, self._current_turn_id)
                    if turn > self._fenced_turn_id:
                        self._emit_semantic(
                            ResponseLifecycleEvent(
                                sequence=self._next_seq(),
                                turn_id=turn,
                                phase="started",
                                response_ref=resp_id[:128],
                            )
                        )
            return

        if event_type == "response.output_audio.delta":
            delta_b64 = event.get("delta")
            if not isinstance(delta_b64, str):
                raise OpenAIRealtimeError("response.output_audio.delta missing string 'delta'")
            try:
                pcm_24k = base64.b64decode(delta_b64, validate=True)
            except (binascii.Error, ValueError) as exc:
                raise OpenAIRealtimeError(
                    "Invalid base64 audio payload in response.output_audio.delta"
                ) from exc

            resp_id = event.get("response_id")
            default_turn = (
                self._fenced_turn_id
                if self._pending_cancel_boundaries > 0
                else self._current_turn_id
            )
            if isinstance(resp_id, str) and resp_id:
                turn_id = self._response_turn_map.get(resp_id)
                if turn_id is None:
                    turn_id = self._record_response_turn(resp_id, default_turn)
            else:
                turn_id = default_turn

            if turn_id <= self._fenced_turn_id:
                return

            pcm_16k = self._resampler_out.resample(pcm_24k)
            frames = self._packer.push_bytes(pcm_16k, turn_id=turn_id)
            for frame in frames:
                if frame.turn_id is not None and frame.turn_id <= self._fenced_turn_id:
                    return
                await self._put_outbound_bounded(frame)
            return

        if event_type in {"response.output_audio.done", "response.done"}:
            resp_obj = event.get("response") if isinstance(event.get("response"), dict) else None
            status = resp_obj.get("status") if resp_obj is not None else None
            resp_id = event.get("response_id")
            if resp_id is None and resp_obj is not None:
                resp_id = resp_obj.get("id")
            if isinstance(resp_id, str) and resp_id in self._response_turn_map:
                turn_id = self._response_turn_map[resp_id]
            else:
                turn_id = (
                    self._fenced_turn_id
                    if self._pending_cancel_boundaries > 0
                    else self._current_turn_id
                )

            if event_type == "response.done" and self._semantic is not None:
                outputs = resp_obj.get("output") if resp_obj is not None else None
                if status in (None, "completed") and isinstance(outputs, list):
                    for item in outputs:
                        if (
                            isinstance(item, dict)
                            and item.get("type") == "function_call"
                            and item.get("status") in (None, "completed")
                        ):
                            self._surface_tool_call(
                                call_id=item.get("call_id"),
                                name=item.get("name"),
                                arguments=item.get("arguments"),
                                resp_id=resp_id,
                            )
                phase = _RESPONSE_PHASES.get(status if isinstance(status, str) else "completed")
                if phase is not None and (turn_id > self._fenced_turn_id or phase == "cancelled"):
                    self._emit_semantic(
                        ResponseLifecycleEvent(
                            sequence=self._next_seq(),
                            turn_id=turn_id,
                            phase=phase,
                            response_ref=resp_id[:128] if isinstance(resp_id, str) else None,
                        )
                    )
            if status == "cancelled":
                self._resampler_out.reset()
                self._packer.reset()
            elif turn_id > self._fenced_turn_id:
                tail = self._packer.flush_partial(turn_id=turn_id)
                if tail is not None:
                    await self._put_outbound_bounded(tail)
            if event_type == "response.done":
                if isinstance(resp_id, str) and resp_id == self._active_response_id:
                    self._active_response_id = None
                if status == "cancelled":
                    if self._pending_cancel_acks > 0:
                        self._pending_cancel_acks -= 1
                    if self._pending_cancel_boundaries > 0:
                        self._pending_cancel_boundaries -= 1
                elif status == "failed":
                    status_details = (
                        resp_obj.get("status_details") if resp_obj is not None else None
                    )
                    err_obj = (
                        status_details.get("error") if isinstance(status_details, dict) else None
                    )
                    if isinstance(err_obj, dict):
                        code = err_obj.get("code") or err_obj.get("type") or "response_failed"
                        msg = str(err_obj.get("message") or "OpenAI Realtime response failed")
                        safe_msg = sanitize_provider_message(msg, self._config.api_key)
                        raise OpenAIRealtimeError(
                            f"OpenAI Realtime response failed ({code}): {safe_msg}"
                        )
                    raise OpenAIRealtimeError("OpenAI Realtime response failed")
                elif status == "incomplete":
                    status_details = (
                        resp_obj.get("status_details") if resp_obj is not None else None
                    )
                    reason = "incomplete"
                    if isinstance(status_details, dict):
                        raw_reason = status_details.get("reason") or status_details.get("type")
                        if raw_reason:
                            reason = sanitize_provider_message(
                                str(raw_reason), self._config.api_key
                            )
                    raise OpenAIRealtimeError(f"OpenAI Realtime response incomplete ({reason})")
            return

        self._handle_semantic_event(event_type, event)

    async def send_frame(self, frame: AudioFrame) -> None:
        """Validate, enqueue, resample (16 kHz -> 24 kHz), and stream an inbound frame."""
        validate_inbound_frame(frame)
        self._raise_if_closed()

        await self._ensure_connected()
        self._raise_if_closed()

        try:
            self._inbound_queue.put_nowait(frame)
            return
        except asyncio.QueueFull:
            pass

        put_task = asyncio.create_task(self._inbound_queue.put(frame))
        close_task = asyncio.create_task(self._closed_event.wait())
        try:
            done, pending = await asyncio.wait(
                {put_task, close_task},
                timeout=self._backpressure_timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

            if self._closed or close_task in done:
                if put_task in done:
                    _drain_queue_nowait(self._inbound_queue)
                self._raise_if_closed()
            if put_task not in done:
                raise MediaBackpressureOverflowError(
                    "OpenAI Realtime inbound audio queue saturated"
                )
        finally:
            for task in (put_task, close_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(put_task, close_task, return_exceptions=True)
            if self._closed:
                _drain_queue_nowait(self._inbound_queue)

    async def receive_frame(self) -> AudioFrame | None:
        """Receive the next resampled 16 kHz PCM16LE AudioFrame, or None on clean EOF."""
        if self._terminal_error is not None:
            raise self._terminal_error
        if self._eof_reached and self._outbound_queue.empty():
            self._eof_delivered = True
            return None
        if self._closed and self._outbound_queue.empty():
            if self._eof_delivered:
                return None
            raise MediaPortClosedError("OpenAIRealtimeMediaAdapter is closed")

        await self._ensure_connected()

        while True:
            if self._eof_reached and self._outbound_queue.empty():
                self._eof_delivered = True
                return None
            item = await self._outbound_queue.get()
            if isinstance(item, _ErrorSentinel):
                raise item.error
            if isinstance(item, _EOFSentinel):
                self._eof_delivered = True
                return None
            if item.turn_id is not None and item.turn_id > self._committed_turn_id:
                await self._turn_transition_event.wait()
                if self._terminal_error is not None:
                    raise self._terminal_error
                if self._closed and self._outbound_queue.empty():
                    if self._eof_delivered:
                        return None
                    raise MediaPortClosedError("OpenAIRealtimeMediaAdapter is closed")
            if item.turn_id is not None and item.turn_id <= self._fenced_turn_id:
                continue
            seq = self._delivered_outbound_seq
            self._delivered_outbound_seq += 1
            if item.sequence != seq:
                item = AudioFrame(
                    payload=item.payload,
                    format=item.format,
                    sample_rate=item.sample_rate,
                    channels=item.channels,
                    sequence=seq,
                    timestamp_ms=seq * GATEWAY_FRAME_DURATION_MS,
                    turn_id=item.turn_id,
                )
            return item

    async def cancel_turn(self, turn_id: int) -> None:
        """Fence stale output for ``turn_id`` and send ``response.cancel`` to OpenAI."""
        if self._closed:
            raise MediaPortClosedError("OpenAIRealtimeMediaAdapter is closed")

        async with self._cancel_lock:
            self._turn_transition_event.clear()
            try:
                self._fenced_turn_id = max(self._fenced_turn_id, turn_id)
                self._current_turn_id = max(self._current_turn_id, turn_id + 1)
                if self._transport is not None and self._active_response_id is None:
                    # A response.created for the interrupted generation may still be in-flight
                    # or buffered on the socket; fence it until its terminal boundary arrives.
                    self._pending_cancel_boundaries += 1
                self._packer.reset()
                self._resampler_out.reset()
                for cid, turn in self._tool_calls.cancel_through_turn(self._fenced_turn_id):
                    self._emit_tool_cancel(cid, turn, "turn_interrupted")

                # Purge locally queued frames belonging to superseded turns
                retained: list[AudioFrame | _EOFSentinel | _ErrorSentinel] = []
                while not self._outbound_queue.empty():
                    try:
                        item = self._outbound_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    if isinstance(item, AudioFrame):
                        if item.turn_id is not None and item.turn_id > self._fenced_turn_id:
                            retained.append(item)
                    else:
                        retained.append(item)

                for item in retained:
                    try:
                        self._outbound_queue.put_nowait(item)
                    except asyncio.QueueFull:
                        break

                if self._transport is not None and not self._closed:
                    payload: dict[str, Any] = {"type": "response.cancel"}
                    self._pending_cancel_acks += 1
                    try:
                        await asyncio.wait_for(
                            self._transport.send_json(payload),
                            timeout=self._config.cancel_timeout_seconds,
                        )
                    except TimeoutError as exc:
                        self._pending_cancel_acks = max(0, self._pending_cancel_acks - 1)
                        raise OpenAIRealtimeError("Timed out sending response.cancel") from exc
            finally:
                self._committed_turn_id = max(self._committed_turn_id, self._current_turn_id)
                self._turn_transition_event.set()

    async def push_eof(self, timeout: float | None = None) -> None:
        """Signal clean end-of-stream once queued inbound frames have been transmitted."""
        if self._closed or self._eof_reached:
            return
        wait_s = min(timeout if timeout is not None and timeout > 0 else 0.5, 0.5)
        deadline = time.monotonic() + wait_s
        while not self._inbound_queue.empty() and not self._closed and time.monotonic() < deadline:
            await asyncio.sleep(0.005)
        self._eof_reached = True
        self._close_semantic("local_eof")
        if self._receiver_task is not None and not self._receiver_task.done():
            self._receiver_task.cancel()
        try:
            self._outbound_queue.put_nowait(_EOF)
        except asyncio.QueueFull:
            pass

    async def close(self) -> None:
        """Idempotently close the adapter, cancel background tasks, and close transport."""
        self._closed = True
        self._closed_event.set()
        self._turn_transition_event.set()
        self._close_semantic("local_close")
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._perform_close())
        await asyncio.shield(self._close_task)

    async def _perform_close(self) -> None:
        """Execute full adapter shutdown once in an independently owned task."""
        tasks: list[asyncio.Task[None]] = []
        for task in (self._sender_task, self._receiver_task):
            if task is not None and not task.done():
                task.cancel()
                tasks.append(task)

        if tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True),
                    timeout=self._config.close_timeout_seconds,
                )
            except TimeoutError:
                pass

        if self._transport is not None:
            await self._close_transport_bounded(self._transport)

        _drain_queue_nowait(self._inbound_queue)
        _drain_queue_nowait(self._outbound_queue)
        self._response_turn_map.clear()
        try:
            self._outbound_queue.put_nowait(_EOF)
        except asyncio.QueueFull:
            pass


def create_openai_realtime_adapter_factory(
    config: OpenAIRealtimeConfig,
    *,
    transport_connector: OpenAIRealtimeTransportConnector | None = None,
) -> Callable[..., OpenAIRealtimeMediaAdapter]:
    """Build a synchronous ``ai_media_port_factory`` bound to ``config``.

    Compatible with ``create_gateway_app(ai_media_port_factory=...)``; receives
    verified ``call_id`` and ``tenant_id`` per call session.
    """

    def _factory(*, call_id: str, tenant_id: str, **_kwargs: Any) -> OpenAIRealtimeMediaAdapter:
        return OpenAIRealtimeMediaAdapter(
            call_id=call_id,
            tenant_id=tenant_id,
            config=config,
            transport_connector=transport_connector,
        )

    return _factory
