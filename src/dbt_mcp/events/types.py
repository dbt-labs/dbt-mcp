from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from typing import Any, Literal

from pydantic import BaseModel, Field

EVENTS_EXTENSION_ID = "io.modelcontextprotocol/events"
SUBSCRIPTION_ID_META_KEY = "io.modelcontextprotocol/subscriptionId"

DeliveryMode = Literal["poll", "push", "webhook"]


class EventTypeDescriptor(BaseModel):
    """SEP-3415 event type descriptor returned by events/list."""

    name: str
    description: str
    delivery: list[DeliveryMode]
    inputSchema: dict[str, Any]
    payloadSchema: dict[str, Any]
    meta: dict[str, Any] | None = Field(default=None, alias="_meta")

    model_config = {"populate_by_name": True}


class EventOccurrence(BaseModel):
    """SEP-3415 event occurrence delivered via poll, push, or webhook."""

    eventId: str
    name: str
    timestamp: str
    data: dict[str, Any]
    cursor: str | None = None
    meta: dict[str, Any] | None = Field(default=None, alias="_meta")

    model_config = {"populate_by_name": True}

    def to_wire(self, *, include_cursor: bool = True) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "eventId": self.eventId,
            "name": self.name,
            "timestamp": self.timestamp,
            "data": self.data,
        }
        if include_cursor:
            payload["cursor"] = self.cursor
        if self.meta is not None:
            payload["_meta"] = self.meta
        return payload


class EventsPollParams(BaseModel):
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    cursor: str | None = None
    maxAgeMs: int | None = None
    maxEvents: int | None = None


class EventsStreamParams(BaseModel):
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    cursor: str | None = None
    maxAgeMs: int | None = None
    heartbeatMs: int | None = None


class WebhookDeliveryConfig(BaseModel):
    mode: Literal["webhook"] = "webhook"
    url: str
    secret: str


class EventsSubscribeParams(BaseModel):
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    delivery: WebhookDeliveryConfig
    cursor: str | None = None
    maxAgeMs: int | None = None
    ttlMs: int | None = None


class EventsUnsubscribeParams(BaseModel):
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    delivery: dict[str, Any]


def encode_cursor(seq: int) -> str:
    raw = json.dumps({"v": 1, "seq": seq}, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> int | None:
    try:
        padding = "=" * (-len(cursor) % 4)
        raw = base64.urlsafe_b64decode(cursor + padding)
        parsed = json.loads(raw.decode("utf-8"))
        if isinstance(parsed, dict) and isinstance(parsed.get("seq"), int):
            return parsed["seq"]
    except Exception:
        return None
    return None


def verify_dbt_cloud_webhook_signature(
    raw_body: bytes, auth_header: str | None, hmac_secret: str
) -> bool:
    """Verify dbt Cloud's outbound webhook Authorization header (HMAC-SHA256 hex)."""
    if not auth_header:
        return False
    expected = hmac.new(
        hmac_secret.encode("utf-8"), raw_body, hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected, auth_header.strip())


def validate_standard_webhook_secret(secret: str) -> bytes:
    """Validate SEP-3415 Standard Webhooks secret: 'whsec_' + base64(24..64 bytes)."""
    if not secret.startswith("whsec_"):
        raise ValueError("delivery.secret must start with 'whsec_'")
    raw_b64 = secret[len("whsec_") :]
    try:
        key_bytes = base64.b64decode(raw_b64, validate=True)
    except Exception as e:
        raise ValueError("delivery.secret must be valid base64 after 'whsec_'") from e
    if not (24 <= len(key_bytes) <= 64):
        raise ValueError("delivery.secret must decode to 24..64 random bytes")
    return key_bytes


def sign_standard_webhook(
    secret: str, webhook_id: str, timestamp: int | None, body: bytes
) -> dict[str, str]:
    """Produce Standard Webhooks signing headers per SEP-3415."""
    key_bytes = validate_standard_webhook_secret(secret)
    ts = int(time.time()) if timestamp is None else timestamp
    signed_content = f"{webhook_id}.{ts}.".encode() + body
    digest = hmac.new(key_bytes, signed_content, hashlib.sha256).digest()
    sig_b64 = base64.b64encode(digest).decode("ascii")
    return {
        "webhook-id": webhook_id,
        "webhook-timestamp": str(ts),
        "webhook-signature": f"v1,{sig_b64}",
    }


def derive_subscription_id(
    principal: str, url: str, name: str, arguments: dict[str, Any]
) -> str:
    canonical = json.dumps(
        {"principal": principal, "url": url, "name": name, "arguments": arguments},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    digest = hashlib.sha256(canonical).hexdigest()[:16]
    return f"sub_{digest}"


# Canonical dbt platform event type descriptors advertised via events/list.
# Per SEP-3415 security guidance, payloads are intentionally minimal triage
# records (identifiers + status); the agent fetches full logs/artifacts via
# existing dbt-mcp Admin API tools (get_job_run_error, get_job_run_details, etc.).
JOB_RUN_PAYLOAD_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": ["account_id", "project_id", "job_id", "run_id", "run_status"],
    "properties": {
        "account_id": {"type": "integer"},
        "project_id": {"type": "integer"},
        "project_name": {"type": ["string", "null"]},
        "environment_id": {"type": ["integer", "null"]},
        "environment_name": {"type": ["string", "null"]},
        "job_id": {"type": "integer"},
        "job_name": {"type": ["string", "null"]},
        "run_id": {"type": "integer"},
        "run_status": {"type": "string"},
        "run_status_code": {"type": "integer"},
        "run_status_message": {"type": ["string", "null"]},
        "run_reason": {"type": ["string", "null"]},
        "run_url": {"type": ["string", "null"]},
        "finished_at": {"type": ["string", "null"], "format": "date-time"},
        "source": {
            "type": "string",
            "enum": ["webhook", "admin_api_poll", "simulated"],
        },
    },
}

DBT_EVENT_DESCRIPTORS: list[EventTypeDescriptor] = [
    EventTypeDescriptor(
        name="dbt.job.run.failed",
        description=(
            "Fires when a dbt platform job run finishes with an Error status "
            "(status code 20) and artifacts are ready for inspection via "
            "get_job_run_error / get_job_run_details."
        ),
        delivery=["push", "poll", "webhook"],
        inputSchema={
            "type": "object",
            "properties": {
                "project_id": {
                    "type": "integer",
                    "description": "Only emit failures for this dbt project ID.",
                },
                "environment_id": {
                    "type": "integer",
                    "description": "Only emit failures for this dbt environment ID.",
                },
                "job_ids": {
                    "type": "array",
                    "items": {"type": "integer"},
                    "description": "Only emit failures for these dbt job definition IDs.",
                },
            },
        },
        payloadSchema=JOB_RUN_PAYLOAD_SCHEMA,
    ),
    EventTypeDescriptor(
        name="dbt.job.run.completed",
        description=(
            "Fires when a dbt platform job run completes (Success, Error, or Cancelled) "
            "after metadata and artifacts have been ingested."
        ),
        delivery=["push", "poll", "webhook"],
        inputSchema={
            "type": "object",
            "properties": {
                "project_id": {
                    "type": "integer",
                    "description": "Only emit completions for this dbt project ID.",
                },
                "environment_id": {
                    "type": "integer",
                    "description": "Only emit completions for this dbt environment ID.",
                },
                "job_ids": {
                    "type": "array",
                    "items": {"type": "integer"},
                    "description": "Only emit completions for these dbt job definition IDs.",
                },
                "status_filter": {
                    "type": "string",
                    "enum": ["all", "success", "error", "cancelled"],
                    "default": "all",
                    "description": "Filter completed runs by terminal status.",
                },
            },
        },
        payloadSchema=JOB_RUN_PAYLOAD_SCHEMA,
    ),
]
