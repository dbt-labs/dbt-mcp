from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import os

import httpx
import pytest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from dbt_mcp.events.hub import DbtEventHub
from dbt_mcp.events.transport import mount_events_on_starlette_app
from dbt_mcp.events.types import (
    EVENTS_EXTENSION_ID,
    SUBSCRIPTION_ID_META_KEY,
    sign_standard_webhook,
    verify_dbt_cloud_webhook_signature,
)


def _sample_dbt_webhook(
    *,
    run_id: int = 532648476,
    job_id: int = 1175456,
    project_id: int = 445414,
    event_type: str = "job.run.completed",
    run_status: str = "Error",
    run_status_code: int = 20,
) -> dict:
    return {
        "accountId": 51798,
        "webhookId": "wsu_test123",
        "eventId": f"wev_{run_id}_{event_type}",
        "timestamp": "2026-12-07T19:31:08Z",
        "eventType": event_type,
        "webhookName": "agent-notify-demo",
        "data": {
            "jobId": str(job_id),
            "jobName": "Daily Prod Build",
            "runId": str(run_id),
            "environmentId": "315473",
            "environmentName": "Production",
            "dbtVersion": "2.0.0",
            "projectName": "Analytics Core",
            "projectId": str(project_id),
            "runStatus": run_status,
            "runStatusCode": run_status_code,
            "runStatusMessage": "Database Error in model fct_orders",
            "runReason": "Scheduled run",
            "runStartedAt": "2026-12-07T19:29:00Z",
            "runFinishedAt": "2026-12-07T19:31:08Z",
        },
    }


def _make_test_app(webhook_secret: str | None = None) -> tuple[Starlette, DbtEventHub]:
    async def mock_mcp(request: Request) -> JSONResponse:
        body = await request.json()
        if body.get("method") == "initialize":
            return JSONResponse(
                {
                    "jsonrpc": "2.0",
                    "id": body.get("id"),
                    "result": {
                        "protocolVersion": "2026-07-28",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "dbt", "version": "test"},
                    },
                }
            )
        return JSONResponse({"jsonrpc": "2.0", "id": body.get("id"), "result": {}})

    app = Starlette(routes=[Route("/mcp", endpoint=mock_mcp, methods=["POST"])])
    hub = DbtEventHub(admin_api_config_provider=None, webhook_secret=webhook_secret)
    mount_events_on_starlette_app(app, hub, mcp_path="/mcp")
    return app, hub


@pytest.mark.asyncio
async def test_initialize_advertises_events_extension() -> None:
    app, _ = _make_test_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2026-07-28", "capabilities": {}},
            },
        )
    assert resp.status_code == 200
    body = resp.json()
    extensions = body["result"]["capabilities"]["extensions"]
    assert EVENTS_EXTENSION_ID in extensions
    assert extensions[EVENTS_EXTENSION_ID] == {"listChanged": False}


@pytest.mark.asyncio
async def test_events_list_and_poll_lifecycle() -> None:
    app, _ = _make_test_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Discover event types
        list_resp = await client.post(
            "/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "events/list", "params": {}}
        )
        assert list_resp.status_code == 200
        events_meta = list_resp.json()["result"]["events"]
        names = {e["name"] for e in events_meta}
        assert "dbt.job.run.failed" in names
        assert "dbt.job.run.completed" in names

        # 2. Bootstrap poll with null cursor ("start from now")
        poll_init = await client.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "events/poll",
                "params": {
                    "name": "dbt.job.run.failed",
                    "arguments": {"project_id": 445414},
                    "cursor": None,
                },
            },
        )
        init_res = poll_init.json()["result"]
        assert init_res["events"] == []
        cursor = init_res["cursor"]
        assert cursor is not None

        # 3. Deliver a failing webhook for another project (should be filtered out)
        #    and one for project 445414 (should match)
        await client.post("/webhooks/dbt", json=_sample_dbt_webhook(run_id=101, project_id=999))
        await client.post("/webhooks/dbt", json=_sample_dbt_webhook(run_id=102, project_id=445414))

        # 4. Poll with saved cursor -> gets only run 102
        poll_next = await client.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "events/poll",
                "params": {
                    "name": "dbt.job.run.failed",
                    "arguments": {"project_id": 445414},
                    "cursor": cursor,
                },
            },
        )
        next_res = poll_next.json()["result"]
        assert len(next_res["events"]) == 1
        assert next_res["events"][0]["data"]["run_id"] == 102
        assert next_res["events"][0]["name"] == "dbt.job.run.failed"

        # 5. Poll again with new cursor -> empty
        poll_empty = await client.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 4,
                "method": "events/poll",
                "params": {
                    "name": "dbt.job.run.failed",
                    "arguments": {"project_id": 445414},
                    "cursor": next_res["cursor"],
                },
            },
        )
        assert poll_empty.json()["result"]["events"] == []


@pytest.mark.asyncio
async def test_dbt_webhook_hmac_verification() -> None:
    secret = "super-secret-dbt-webhook-key"
    app, _ = _make_test_app(webhook_secret=secret)
    payload = _sample_dbt_webhook(run_id=555)
    raw = json.dumps(payload).encode("utf-8")
    good_sig = hmac.new(secret.encode("utf-8"), raw, hashlib.sha256).hexdigest()

    assert verify_dbt_cloud_webhook_signature(raw, good_sig, secret)
    assert not verify_dbt_cloud_webhook_signature(raw, "bad-sig", secret)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        bad_resp = await client.post(
            "/webhooks/dbt", content=raw, headers={"Authorization": "wrong"}
        )
        assert bad_resp.status_code == 401

        ok_resp = await client.post(
            "/webhooks/dbt", content=raw, headers={"Authorization": good_sig}
        )
        assert ok_resp.status_code == 200
        assert len(ok_resp.json()["emitted"]) == 2  # failed + completed


@pytest.mark.asyncio
async def test_events_subscribe_and_standard_webhooks_signing() -> None:
    app, hub = _make_test_app()
    raw_secret = base64.b64encode(os.urandom(32)).decode("ascii")
    whsec = f"whsec_{raw_secret}"

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Invalid secret rejected
        bad = await client.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "events/subscribe",
                "params": {
                    "name": "dbt.job.run.failed",
                    "delivery": {"url": "https://example.com/hook", "secret": "not-valid"},
                },
            },
        )
        assert "error" in bad.json()
        assert bad.json()["error"]["code"] == -32602

        # Valid subscribe
        ok = await client.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "events/subscribe",
                "params": {
                    "name": "dbt.job.run.failed",
                    "arguments": {"project_id": 445414},
                    "delivery": {"url": "https://example.com/hook", "secret": whsec},
                    "ttlMs": 120_000,
                },
            },
        )
        res = ok.json()["result"]
        assert res["id"].startswith("sub_")
        assert res["refreshBefore"] is not None
        assert hub.stats()["webhook_subscriptions"] == 1

    # Verify Standard Webhooks signing helper
    headers = sign_standard_webhook(whsec, "msg_123", 1739980800, b'{"hello":"world"}')
    assert headers["webhook-id"] == "msg_123"
    assert headers["webhook-signature"].startswith("v1,")


@pytest.mark.asyncio
async def test_events_stream_delivers_active_and_events() -> None:
    import socket

    import uvicorn

    app, hub = _make_test_app()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(config)
    server_task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.02)

    frames: list[dict] = []

    async def publish_soon() -> None:
        await asyncio.sleep(0.1)
        hub.ingest_dbt_webhook(_sample_dbt_webhook(run_id=777, project_id=445414))

    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
            pub_task = asyncio.create_task(publish_soon())
            async with client.stream(
                "POST",
                "/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 42,
                    "method": "events/stream",
                    "params": {
                        "name": "dbt.job.run.failed",
                        "arguments": {"project_id": 445414},
                        "heartbeatMs": 5000,
                    },
                },
            ) as resp:
                assert resp.status_code == 200
                async for line in resp.aiter_lines():
                    if line.startswith("data:"):
                        frames.append(json.loads(line[len("data:") :].strip()))
                        if len(frames) >= 2:
                            break
            await pub_task
    finally:
        server.should_exit = True
        await server_task

    assert frames[0]["method"] == "notifications/events/active"
    assert frames[0]["params"]["_meta"][SUBSCRIPTION_ID_META_KEY] == 42
    assert frames[1]["method"] == "notifications/events/event"
    assert frames[1]["params"]["data"]["run_id"] == 777
    assert frames[1]["params"]["_meta"][SUBSCRIPTION_ID_META_KEY] == 42
