from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from dbt_mcp.config.config_providers import AdminApiConfig, ConfigProvider
from dbt_mcp.dbt_admin.client import DbtAdminAPIClient
from dbt_mcp.events.types import (
    DBT_EVENT_DESCRIPTORS,
    EventOccurrence,
    EventsPollParams,
    EventsStreamParams,
    EventsSubscribeParams,
    EventsUnsubscribeParams,
    EventTypeDescriptor,
    decode_cursor,
    derive_subscription_id,
    encode_cursor,
    sign_standard_webhook,
    validate_standard_webhook_secret,
)

logger = logging.getLogger(__name__)

DEFAULT_RING_BUFFER_SIZE = 500
DEFAULT_NEXT_POLL_MS = 5000
DEFAULT_WEBHOOK_TTL_MS = 3_600_000  # 1 hour
MIN_WEBHOOK_TTL_MS = 60_000  # 1 minute
MAX_WEBHOOK_TTL_MS = 86_400_000  # 24 hours
DEFAULT_ADMIN_POLL_INTERVAL_SECONDS = 10.0


@dataclass
class _BufferedEvent:
    seq: int
    recorded_at: float
    occurrence: EventOccurrence


@dataclass(eq=False)
class _StreamSubscriber:
    name: str
    arguments: dict[str, Any]
    queue: asyncio.Queue[EventOccurrence]


@dataclass
class _WebhookSubscription:
    id: str
    principal: str
    name: str
    arguments: dict[str, Any]
    url: str
    secret: str
    expires_at: datetime | None
    active: bool = True
    consecutive_failures: int = 0
    last_status_code: int | None = None
    extra_tasks: set[asyncio.Task[Any]] = field(default_factory=set)


def _parse_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _matches_arguments(
    event_name: str, arguments: dict[str, Any], occurrence: EventOccurrence
) -> bool:
    if occurrence.name != event_name:
        return False
    data = occurrence.data

    project_id = _parse_int(arguments.get("project_id"))
    if project_id is not None and _parse_int(data.get("project_id")) != project_id:
        return False

    env_id = _parse_int(arguments.get("environment_id"))
    if env_id is not None and _parse_int(data.get("environment_id")) != env_id:
        return False

    job_ids = arguments.get("job_ids")
    if isinstance(job_ids, list) and job_ids:
        allowed = {_parse_int(j) for j in job_ids}
        if _parse_int(data.get("job_id")) not in allowed:
            return False

    if event_name == "dbt.job.run.completed":
        status_filter = str(arguments.get("status_filter", "all")).lower()
        if status_filter != "all":
            run_status = str(data.get("run_status", "")).lower()
            if status_filter == "error" and run_status not in ("error", "errored"):
                return False
            if status_filter == "success" and run_status != "success":
                return False
            if status_filter == "cancelled" and run_status != "cancelled":
                return False

    return True


class DbtEventHub:
    """In-process SEP-3415 event hub for dbt-mcp.

    Bridges dbt platform event sources (outbound dbt Cloud webhooks and/or
    Admin API run polling) to MCP Events delivery modes: poll, push (SSE),
    and Standard Webhooks.
    """

    def __init__(
        self,
        admin_api_config_provider: ConfigProvider[AdminApiConfig] | None = None,
        *,
        buffer_size: int = DEFAULT_RING_BUFFER_SIZE,
        admin_poll_interval_seconds: float = DEFAULT_ADMIN_POLL_INTERVAL_SECONDS,
        webhook_secret: str | None = None,
    ) -> None:
        self._descriptors: dict[str, EventTypeDescriptor] = {
            d.name: d for d in DBT_EVENT_DESCRIPTORS
        }
        self._buffer: deque[_BufferedEvent] = deque(maxlen=buffer_size)
        self._seq: int = 0
        self._seen_event_keys: set[tuple[str, str]] = set()
        self._stream_subscribers: set[_StreamSubscriber] = set()
        self._webhook_subscriptions: dict[str, _WebhookSubscription] = {}
        self._admin_client = (
            DbtAdminAPIClient(admin_api_config_provider)
            if admin_api_config_provider is not None
            else None
        )
        self._admin_poll_interval_seconds = admin_poll_interval_seconds
        self._webhook_secret = webhook_secret
        self._poller_task: asyncio.Task[None] | None = None
        self._seen_admin_run_ids: set[int] = set()
        self._admin_seeded: bool = False
        self._last_admin_sync: float = 0.0

    @property
    def webhook_secret(self) -> str | None:
        return self._webhook_secret

    @property
    def head_cursor(self) -> str:
        return encode_cursor(self._seq)

    def stats(self) -> dict[str, Any]:
        return {
            "seq": self._seq,
            "buffered_events": len(self._buffer),
            "active_streams": len(self._stream_subscribers),
            "webhook_subscriptions": len(self._webhook_subscriptions),
            "admin_poller_running": (
                self._poller_task is not None and not self._poller_task.done()
            ),
        }

    def list_events(self) -> dict[str, Any]:
        return {
            "resultType": "complete",
            "events": [
                d.model_dump(by_alias=True, exclude_none=True)
                for d in self._descriptors.values()
            ],
        }

    def _validate_event_name(self, name: str) -> EventTypeDescriptor:
        descriptor = self._descriptors.get(name)
        if descriptor is None:
            raise LookupError(f"Unknown event type: {name}")
        return descriptor

    def publish(self, occurrence: EventOccurrence) -> EventOccurrence | None:
        """Record an occurrence, fan out to live push streams and webhooks."""
        dedup_key = (occurrence.name, occurrence.eventId)
        if dedup_key in self._seen_event_keys:
            logger.debug("Skipping duplicate event %s (%s)", occurrence.eventId, occurrence.name)
            return None

        self._seen_event_keys.add(dedup_key)
        self._seq += 1
        cursor = encode_cursor(self._seq)
        stamped = occurrence.model_copy(update={"cursor": cursor})
        self._buffer.append(
            _BufferedEvent(seq=self._seq, recorded_at=time.time(), occurrence=stamped)
        )

        for sub in list(self._stream_subscribers):
            if _matches_arguments(sub.name, sub.arguments, stamped):
                try:
                    sub.queue.put_nowait(stamped)
                except asyncio.QueueFull:
                    logger.warning("Dropping event for slow stream subscriber (%s)", sub.name)

        self._dispatch_webhooks(stamped)
        return stamped

    def _dispatch_webhooks(self, occurrence: EventOccurrence) -> None:
        now = datetime.now(UTC)
        for sub_id, sub in list(self._webhook_subscriptions.items()):
            if sub.expires_at is not None and sub.expires_at <= now:
                self._webhook_subscriptions.pop(sub_id, None)
                continue
            if not sub.active:
                continue
            if not _matches_arguments(sub.name, sub.arguments, occurrence):
                continue
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                continue
            task = loop.create_task(self._deliver_webhook_once(sub, occurrence))
            sub.extra_tasks.add(task)
            task.add_done_callback(sub.extra_tasks.discard)

    async def _deliver_webhook_once(
        self, sub: _WebhookSubscription, occurrence: EventOccurrence
    ) -> None:
        body = json.dumps(occurrence.to_wire(include_cursor=True)).encode("utf-8")
        webhook_id = f"msg_{uuid.uuid4().hex}"
        headers = {
            "Content-Type": "application/json",
            "X-MCP-Subscription-Id": sub.id,
            **sign_standard_webhook(sub.secret, webhook_id, None, body),
        }
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(sub.url, content=body, headers=headers)
                sub.last_status_code = resp.status_code
                if 200 <= resp.status_code < 300:
                    sub.consecutive_failures = 0
                else:
                    sub.consecutive_failures += 1
                    logger.warning(
                        "Webhook delivery to %s failed with HTTP %s",
                        sub.url,
                        resp.status_code,
                    )
        except Exception as exc:
            sub.consecutive_failures += 1
            logger.warning("Webhook delivery to %s raised %s", sub.url, exc)

    async def poll(self, params: EventsPollParams) -> dict[str, Any]:
        """Handle SEP-3415 events/poll."""
        self._validate_event_name(params.name)

        # Opportunistically sync from dbt Cloud Admin API if configured.
        if (
            self._admin_client is not None
            and time.time() - self._last_admin_sync >= self._admin_poll_interval_seconds
        ):
            try:
                await self.sync_from_admin_api()
            except Exception as exc:
                logger.warning("Admin API event sync failed during poll: %s", exc)

        # SEP-3415: null cursor means "start from now" -> return empty list + current cursor.
        if params.cursor is None:
            return {
                "resultType": "complete",
                "events": [],
                "cursor": self.head_cursor,
                "truncated": False,
                "hasMore": False,
                "nextPollMs": DEFAULT_NEXT_POLL_MS,
            }

        cursor_seq = decode_cursor(params.cursor)
        if cursor_seq is None:
            raise ValueError("Invalid cursor")

        truncated = False
        if self._buffer and cursor_seq < self._buffer[0].seq - 1:
            truncated = True

        cutoff_ts: float | None = None
        if params.maxAgeMs is not None:
            cutoff_ts = time.time() - (params.maxAgeMs / 1000.0)

        matched: list[_BufferedEvent] = []
        for entry in self._buffer:
            if entry.seq <= cursor_seq:
                continue
            if cutoff_ts is not None and entry.recorded_at < cutoff_ts:
                truncated = True
                continue
            if _matches_arguments(params.name, params.arguments, entry.occurrence):
                matched.append(entry)

        max_events = params.maxEvents if params.maxEvents and params.maxEvents > 0 else 50
        has_more = len(matched) > max_events
        page = matched[:max_events]

        if page:
            next_cursor = encode_cursor(page[-1].seq)
        else:
            next_cursor = self.head_cursor

        return {
            "resultType": "complete",
            "events": [e.occurrence.to_wire(include_cursor=False) for e in page],
            "cursor": next_cursor,
            "truncated": truncated,
            "hasMore": has_more,
            "nextPollMs": DEFAULT_NEXT_POLL_MS,
        }

    @asynccontextmanager
    async def open_stream(
        self, params: EventsStreamParams
    ) -> AsyncIterator[tuple[str, bool, asyncio.Queue[EventOccurrence]]]:
        """Open a push subscription queue for SEP-3415 events/stream."""
        self._validate_event_name(params.name)

        queue: asyncio.Queue[EventOccurrence] = asyncio.Queue(maxsize=256)
        truncated = False

        if params.cursor is not None:
            cursor_seq = decode_cursor(params.cursor)
            if cursor_seq is None:
                raise ValueError("Invalid cursor")
            if self._buffer and cursor_seq < self._buffer[0].seq - 1:
                truncated = True
            cutoff_ts = (
                time.time() - (params.maxAgeMs / 1000.0)
                if params.maxAgeMs is not None
                else None
            )
            for entry in self._buffer:
                if entry.seq <= cursor_seq:
                    continue
                if cutoff_ts is not None and entry.recorded_at < cutoff_ts:
                    truncated = True
                    continue
                if _matches_arguments(params.name, params.arguments, entry.occurrence):
                    queue.put_nowait(entry.occurrence)

        subscriber = _StreamSubscriber(
            name=params.name, arguments=params.arguments, queue=queue
        )
        self._stream_subscribers.add(subscriber)
        self.ensure_background_poller()
        try:
            yield self.head_cursor, truncated, queue
        finally:
            self._stream_subscribers.discard(subscriber)

    def subscribe_webhook(
        self, principal: str, params: EventsSubscribeParams
    ) -> dict[str, Any]:
        """Handle SEP-3415 events/subscribe."""
        self._validate_event_name(params.name)
        if not params.delivery.url.startswith(("https://", "http://127.0.0.1", "http://localhost")):
            raise ValueError("Webhook delivery.url must use https:// (or localhost for local dev)")
        validate_standard_webhook_secret(params.delivery.secret)

        sub_id = derive_subscription_id(
            principal, params.delivery.url, params.name, params.arguments
        )

        # Grant TTL per SEP-3415 rules
        if params.ttlMs is None:
            granted_ms = DEFAULT_WEBHOOK_TTL_MS
        else:
            granted_ms = max(MIN_WEBHOOK_TTL_MS, min(params.ttlMs, MAX_WEBHOOK_TTL_MS))

        expires_at = datetime.now(UTC) + timedelta(milliseconds=granted_ms)
        sub = _WebhookSubscription(
            id=sub_id,
            principal=principal,
            name=params.name,
            arguments=params.arguments,
            url=params.delivery.url,
            secret=params.delivery.secret,
            expires_at=expires_at,
            active=True,
        )
        self._webhook_subscriptions[sub_id] = sub
        self.ensure_background_poller()

        return {
            "resultType": "complete",
            "id": sub_id,
            "refreshBefore": expires_at.isoformat().replace("+00:00", "Z"),
            "cursor": self.head_cursor,
            "truncated": False,
        }

    def unsubscribe_webhook(
        self, principal: str, params: EventsUnsubscribeParams
    ) -> dict[str, Any]:
        """Handle SEP-3415 events/unsubscribe."""
        url = str(params.delivery.get("url", ""))
        sub_id = derive_subscription_id(principal, url, params.name, params.arguments)
        self._webhook_subscriptions.pop(sub_id, None)
        return {"resultType": "complete"}

    def ingest_dbt_webhook(
        self, payload: dict[str, Any], *, source: str = "webhook"
    ) -> list[EventOccurrence]:
        """Normalize a dbt Cloud outbound webhook payload into SEP-3415 events."""
        event_type = str(payload.get("eventType", ""))
        data = payload.get("data") or {}
        run_id = _parse_int(data.get("runId"))
        job_id = _parse_int(data.get("jobId"))
        project_id = _parse_int(data.get("projectId"))
        account_id = _parse_int(payload.get("accountId"))
        if run_id is None or job_id is None or project_id is None or account_id is None:
            raise ValueError("Webhook payload missing required accountId/projectId/jobId/runId")

        run_status = str(data.get("runStatus", "Unknown"))
        run_status_code = _parse_int(data.get("runStatusCode")) or 0
        timestamp = str(
            payload.get("timestamp")
            or datetime.now(UTC).isoformat().replace("+00:00", "Z")
        )
        upstream_event_id = str(payload.get("eventId") or f"dbt_run_{run_id}_{event_type}")

        normalized_data: dict[str, Any] = {
            "account_id": account_id,
            "project_id": project_id,
            "project_name": data.get("projectName"),
            "environment_id": _parse_int(data.get("environmentId")),
            "environment_name": data.get("environmentName"),
            "job_id": job_id,
            "job_name": data.get("jobName"),
            "run_id": run_id,
            "run_status": run_status,
            "run_status_code": run_status_code,
            "run_status_message": data.get("runStatusMessage"),
            "run_reason": data.get("runReason"),
            "run_url": data.get("runUrl"),
            "finished_at": data.get("runFinishedAt") or data.get("runErroredAt"),
            "source": source,
        }

        emitted: list[EventOccurrence] = []

        is_failure = (
            event_type == "job.run.errored"
            or run_status_code == 20
            or run_status.lower() in ("error", "errored")
        )
        if is_failure:
            occ = self.publish(
                EventOccurrence(
                    eventId=f"run_{run_id}_failed",
                    name="dbt.job.run.failed",
                    timestamp=timestamp,
                    data=normalized_data,
                )
            )
            if occ is not None:
                emitted.append(occ)

        if event_type in ("job.run.completed", "job.run.errored"):
            occ = self.publish(
                EventOccurrence(
                    eventId=upstream_event_id,
                    name="dbt.job.run.completed",
                    timestamp=timestamp,
                    data=normalized_data,
                )
            )
            if occ is not None:
                emitted.append(occ)

        return emitted

    def ensure_background_poller(self) -> None:
        if self._admin_client is None:
            return
        if self._poller_task is not None and not self._poller_task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._poller_task = loop.create_task(self._background_poll_loop())

    async def _background_poll_loop(self) -> None:
        logger.info(
            "Starting dbt Cloud Admin API run poller (interval=%ss)",
            self._admin_poll_interval_seconds,
        )
        while self._stream_subscribers or self._webhook_subscriptions:
            try:
                await self.sync_from_admin_api()
            except Exception as exc:
                logger.warning("Background dbt Cloud run poll failed: %s", exc)
            await asyncio.sleep(self._admin_poll_interval_seconds)
        logger.info("Stopping dbt Cloud Admin API run poller (no active subscribers)")

    async def sync_from_admin_api(self) -> list[EventOccurrence]:
        """Poll dbt Cloud Admin API for newly failed runs and publish events."""
        if self._admin_client is None:
            return []
        self._last_admin_sync = time.time()
        config = await self._admin_client.config_provider.get_config()
        response = await self._admin_client._make_request(
            "GET",
            f"/api/v2/accounts/{config.account_id}/runs/",
            params={
                "status": 20,  # Error
                "order_by": "-finished_at",
                "limit": 10,
                "include_related": "['job','environment']",
            },
        )
        runs: list[dict[str, Any]] = response.get("data", [])

        # First sync seeds the watermark so existing historical failures aren't replayed.
        if not self._admin_seeded:
            for run in runs:
                rid = _parse_int(run.get("id"))
                if rid is not None:
                    self._seen_admin_run_ids.add(rid)
            self._admin_seeded = True
            logger.info(
                "Seeded Admin API run poller with %d existing failed runs",
                len(self._seen_admin_run_ids),
            )
            return []

        emitted: list[EventOccurrence] = []
        # Process oldest-first so chronological ordering is preserved.
        for run in reversed(runs):
            rid = _parse_int(run.get("id"))
            if rid is None or rid in self._seen_admin_run_ids:
                continue
            self._seen_admin_run_ids.add(rid)
            occ = self._run_dict_to_failed_event(
                config.account_id, run, source="admin_api_poll"
            )
            published = self.publish(occ)
            if published is not None:
                emitted.append(published)
        return emitted

    async def emit_from_real_run_id(self, run_id: int) -> list[EventOccurrence]:
        """Fetch a real run from dbt Cloud Admin API and emit it as a simulated failure event.

        Useful for live demos: replays a real dbt Cloud run (so dbt-mcp's
        get_job_run_error / get_job_run_details tools return real logs!) without
        waiting for a new Snowflake run to fail.
        """
        if self._admin_client is None:
            raise RuntimeError("Admin API client is not configured")
        config = await self._admin_client.config_provider.get_config()
        response = await self._admin_client._make_request(
            "GET",
            f"/api/v2/accounts/{config.account_id}/runs/{run_id}/",
            params={"include_related": "['job','environment']"},
        )
        run = response.get("data", {})
        occ = self._run_dict_to_failed_event(
            config.account_id,
            run,
            source="simulated",
            event_id_override=f"sim_run_{run_id}_{uuid.uuid4().hex[:8]}",
        )
        published = self.publish(occ)
        return [published] if published is not None else []

    @staticmethod
    def _run_dict_to_failed_event(
        account_id: int,
        run: dict[str, Any],
        *,
        source: str,
        event_id_override: str | None = None,
    ) -> EventOccurrence:
        job = run.get("job") or {}
        env = run.get("environment") or {}
        run_id = int(run["id"])
        finished_at = run.get("finished_at") or datetime.now(UTC).isoformat().replace(
            "+00:00", "Z"
        )
        return EventOccurrence(
            eventId=event_id_override or f"run_{run_id}_failed",
            name="dbt.job.run.failed",
            timestamp=str(finished_at),
            data={
                "account_id": account_id,
                "project_id": int(run.get("project_id") or 0),
                "project_name": None,
                "environment_id": _parse_int(run.get("environment_id") or env.get("id")),
                "environment_name": env.get("name"),
                "job_id": int(run.get("job_definition_id") or job.get("id") or 0),
                "job_name": job.get("name"),
                "run_id": run_id,
                "run_status": str(run.get("status_humanized") or "Error"),
                "run_status_code": int(run.get("status") or 20),
                "run_status_message": run.get("status_message"),
                "run_reason": None,
                "run_url": run.get("href"),
                "finished_at": run.get("finished_at"),
                "source": source,
            },
        )
