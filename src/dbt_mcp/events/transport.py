from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from pydantic import ValidationError
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, StreamingResponse
from starlette.routing import Route
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from dbt_mcp.events.hub import DbtEventHub
from dbt_mcp.events.types import (
    EVENTS_EXTENSION_ID,
    SUBSCRIPTION_ID_META_KEY,
    EventsPollParams,
    EventsStreamParams,
    EventsSubscribeParams,
    EventsUnsubscribeParams,
    verify_dbt_cloud_webhook_signature,
)

logger = logging.getLogger(__name__)

DEFAULT_HEARTBEAT_MS = 15_000
MIN_HEARTBEAT_MS = 1_000
MAX_HEARTBEAT_MS = 60_000

EVENTS_METHODS = frozenset(
    {
        "events/list",
        "events/poll",
        "events/stream",
        "events/subscribe",
        "events/unsubscribe",
    }
)


def _jsonrpc_result(req_id: Any, result: dict[str, Any]) -> JSONResponse:
    return JSONResponse({"jsonrpc": "2.0", "id": req_id, "result": result})


def _jsonrpc_error(
    req_id: Any, code: int, message: str, data: dict[str, Any] | None = None
) -> JSONResponse:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return JSONResponse({"jsonrpc": "2.0", "id": req_id, "error": err})


def _sse_frame(payload: dict[str, Any]) -> bytes:
    return f"data: {json.dumps(payload, separators=(',', ':'))}\n\n".encode()


def _inject_events_capability_into_json_bytes(body: bytes) -> bytes:
    """Inject io.modelcontextprotocol/events into initialize / server/discover responses."""
    try:
        parsed = json.loads(body.decode("utf-8"))
    except Exception:
        return body
    if not isinstance(parsed, dict):
        return body
    result = parsed.get("result")
    if not isinstance(result, dict):
        return body
    capabilities = result.get("capabilities")
    if not isinstance(capabilities, dict):
        return body
    extensions = capabilities.setdefault("extensions", {})
    if isinstance(extensions, dict):
        extensions[EVENTS_EXTENSION_ID] = {"listChanged": False}
    return json.dumps(parsed, separators=(",", ":")).encode("utf-8")


def _inject_events_capability_into_sse_chunk(chunk: bytes) -> bytes:
    """Inject io.modelcontextprotocol/events into SSE data frames for initialize."""
    try:
        text = chunk.decode("utf-8")
    except UnicodeDecodeError:
        return chunk
    out_lines: list[str] = []
    changed = False
    for line in text.splitlines(keepends=True):
        if line.startswith("data:"):
            raw = line[len("data:") :].strip()
            if raw.startswith("{") and '"capabilities"' in raw:
                updated = _inject_events_capability_into_json_bytes(
                    raw.encode("utf-8")
                ).decode("utf-8")
                out_lines.append(f"data: {updated}\n")
                changed = True
                continue
        out_lines.append(line)
    return "".join(out_lines).encode("utf-8") if changed else chunk


class McpEventsASGIMiddleware:
    """ASGI wrapper around FastMCP's Streamable HTTP endpoint adding SEP-3415 Events."""

    def __init__(self, app: ASGIApp, hub: DbtEventHub) -> None:
        self.app = app
        self.hub = hub

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope.get("method") != "POST":
            await self.app(scope, receive, send)
            return

        # Read the JSON-RPC request body once so we can inspect the method and
        # either handle events/* directly or replay the body to the inner MCP app.
        body_chunks: list[bytes] = []
        while True:
            message = await receive()
            if message["type"] == "http.request":
                body_chunks.append(message.get("body", b""))
                if not message.get("more_body", False):
                    break
            elif message["type"] == "http.disconnect":
                return

        raw_body = b"".join(body_chunks)
        parsed: Any = None
        try:
            parsed = json.loads(raw_body.decode("utf-8"))
        except Exception:
            parsed = None

        if isinstance(parsed, dict) and parsed.get("method") in EVENTS_METHODS:
            response = await self._handle_events_rpc(scope, parsed)
            await response(scope, receive, send)
            return

        is_initialize = isinstance(parsed, dict) and parsed.get("method") in (
            "initialize",
            "server/discover",
        )

        body_sent = False

        async def replay_receive() -> Message:
            nonlocal body_sent
            if not body_sent:
                body_sent = True
                return {"type": "http.request", "body": raw_body, "more_body": False}
            return await receive()

        if not is_initialize:
            await self.app(scope, replay_receive, send)
            return

        # Wrap send to advertise io.modelcontextprotocol/events in capabilities.
        response_is_sse = False
        buffered_start: Message | None = None
        buffered_body: list[bytes] = []

        async def capability_injecting_send(message: Message) -> None:
            nonlocal response_is_sse, buffered_start
            if message["type"] == "http.response.start":
                headers = dict(
                    (k.lower(), v) for k, v in message.get("headers", [])
                )
                content_type = headers.get(b"content-type", b"").decode("latin1")
                response_is_sse = "text/event-stream" in content_type
                if response_is_sse:
                    await send(message)
                else:
                    buffered_start = message
                return

            if message["type"] == "http.response.body":
                if response_is_sse:
                    chunk = message.get("body", b"")
                    if chunk:
                        message = {
                            **message,
                            "body": _inject_events_capability_into_sse_chunk(chunk),
                        }
                    await send(message)
                    return

                buffered_body.append(message.get("body", b""))
                if not message.get("more_body", False):
                    new_body = _inject_events_capability_into_json_bytes(
                        b"".join(buffered_body)
                    )
                    if buffered_start is not None:
                        new_headers = [
                            (k, v)
                            for k, v in buffered_start.get("headers", [])
                            if k.lower() != b"content-length"
                        ]
                        new_headers.append(
                            (b"content-length", str(len(new_body)).encode("ascii"))
                        )
                        await send({**buffered_start, "headers": new_headers})
                    await send(
                        {
                            "type": "http.response.body",
                            "body": new_body,
                            "more_body": False,
                        }
                    )
                return

            await send(message)

        await self.app(scope, replay_receive, capability_injecting_send)

    async def _handle_events_rpc(
        self, scope: Scope, payload: dict[str, Any]
    ) -> JSONResponse | StreamingResponse:
        method = payload.get("method")
        req_id = payload.get("id")
        params_dict = payload.get("params") or {}

        # Derive principal from Authorization header (or local dev fallback)
        headers = {k.lower(): v.decode("latin1") for k, v in scope.get("headers", [])}
        auth = headers.get(b"authorization", "")
        principal = f"bearer:{hash(auth)}" if auth else "local-dev"

        try:
            if method == "events/list":
                return _jsonrpc_result(req_id, self.hub.list_events())

            if method == "events/poll":
                params = EventsPollParams.model_validate(params_dict)
                result = await self.hub.poll(params)
                return _jsonrpc_result(req_id, result)

            if method == "events/subscribe":
                params = EventsSubscribeParams.model_validate(params_dict)
                result = self.hub.subscribe_webhook(principal, params)
                return _jsonrpc_result(req_id, result)

            if method == "events/unsubscribe":
                params = EventsUnsubscribeParams.model_validate(params_dict)
                result = self.hub.unsubscribe_webhook(principal, params)
                return _jsonrpc_result(req_id, result)

            if method == "events/stream":
                params = EventsStreamParams.model_validate(params_dict)
                # Validate event name before opening SSE response so invalid
                # subscriptions return a JSON-RPC error immediately per SEP-3415.
                self.hub._validate_event_name(params.name)
                return self._build_stream_response(req_id, params)

            return _jsonrpc_error(req_id, -32601, f"Method not found: {method}")
        except LookupError as exc:
            return _jsonrpc_error(req_id, -32001, str(exc), {"kind": "event"})
        except (ValidationError, ValueError) as exc:
            return _jsonrpc_error(req_id, -32602, f"Invalid params: {exc}")
        except Exception as exc:
            logger.exception("Error handling %s", method)
            return _jsonrpc_error(req_id, -32603, str(exc))

    def _build_stream_response(
        self, req_id: Any, params: EventsStreamParams
    ) -> StreamingResponse:
        requested_hb = params.heartbeatMs or DEFAULT_HEARTBEAT_MS
        heartbeat_ms = max(MIN_HEARTBEAT_MS, min(requested_hb, MAX_HEARTBEAT_MS))
        heartbeat_sec = heartbeat_ms / 1000.0
        sub_meta = {SUBSCRIPTION_ID_META_KEY: req_id}

        async def event_generator():
            async with self.hub.open_stream(params) as (
                initial_cursor,
                truncated,
                queue,
            ):
                # 1. Confirm stream with notifications/events/active
                yield _sse_frame(
                    {
                        "jsonrpc": "2.0",
                        "method": "notifications/events/active",
                        "params": {
                            "cursor": initial_cursor,
                            "truncated": truncated,
                            "heartbeatMs": heartbeat_ms,
                            "_meta": sub_meta,
                        },
                    }
                )

                # 2. Deliver events or periodic heartbeats until client disconnects
                try:
                    while True:
                        try:
                            occ = await asyncio.wait_for(
                                queue.get(), timeout=heartbeat_sec
                            )
                            yield _sse_frame(
                                {
                                    "jsonrpc": "2.0",
                                    "method": "notifications/events/event",
                                    "params": {
                                        **occ.to_wire(include_cursor=True),
                                        "_meta": sub_meta,
                                    },
                                }
                            )
                        except TimeoutError:
                            yield _sse_frame(
                                {
                                    "jsonrpc": "2.0",
                                    "method": "notifications/events/heartbeat",
                                    "params": {
                                        "cursor": self.hub.head_cursor,
                                        "_meta": sub_meta,
                                    },
                                }
                            )
                except asyncio.CancelledError:
                    return

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )


def mount_events_on_starlette_app(
    app: Starlette, hub: DbtEventHub, *, mcp_path: str = "/mcp"
) -> Starlette:
    """Attach SEP-3415 Events middleware and dbt Cloud webhook endpoints to Starlette."""
    for route in app.routes:
        if isinstance(route, Route) and route.path == mcp_path:
            route.app = McpEventsASGIMiddleware(route.app, hub)
            break

    async def handle_dbt_webhook(request: Request) -> JSONResponse:
        raw_body = await request.body()
        if hub.webhook_secret:
            auth_header = request.headers.get("authorization")
            if not verify_dbt_cloud_webhook_signature(
                raw_body, auth_header, hub.webhook_secret
            ):
                return JSONResponse(
                    {"error": "Invalid dbt Cloud webhook signature"}, status_code=401
                )
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except Exception:
            return JSONResponse({"error": "Invalid JSON body"}, status_code=400)

        # dbt Cloud sends a verification ping on webhook test with no run data
        if payload.get("eventType") == "webhook.test":
            return JSONResponse({"status": "ok", "test": True})

        try:
            emitted = hub.ingest_dbt_webhook(payload, source="webhook")
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)

        return JSONResponse(
            {
                "status": "accepted",
                "emitted": [e.to_wire(include_cursor=True) for e in emitted],
            }
        )

    async def handle_simulate_failure(request: Request) -> JSONResponse:
        """Demo/testing helper: emit a failure from a real dbt Cloud run_id or custom payload."""
        try:
            payload = await request.json()
        except Exception:
            return JSONResponse({"error": "Invalid JSON body"}, status_code=400)

        if "run_id" in payload and "eventType" not in payload:
            try:
                emitted = await hub.emit_from_real_run_id(int(payload["run_id"]))
            except Exception as exc:
                return JSONResponse({"error": str(exc)}, status_code=500)
            return JSONResponse(
                {
                    "status": "simulated",
                    "emitted": [e.to_wire(include_cursor=True) for e in emitted],
                }
            )

        try:
            emitted = hub.ingest_dbt_webhook(payload, source="simulated")
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        return JSONResponse(
            {
                "status": "simulated",
                "emitted": [e.to_wire(include_cursor=True) for e in emitted],
            }
        )

    async def handle_events_health(_request: Request) -> JSONResponse:
        return JSONResponse({"status": "ok", **hub.stats()})

    app.routes.extend(
        [
            Route("/webhooks/dbt", endpoint=handle_dbt_webhook, methods=["POST"]),
            Route(
                "/webhooks/dbt/simulate",
                endpoint=handle_simulate_failure,
                methods=["POST"],
            ),
            Route("/events/health", endpoint=handle_events_health, methods=["GET"]),
        ]
    )
    return app
