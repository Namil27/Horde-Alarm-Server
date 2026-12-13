import asyncio
import json
import logging
import math
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Literal

import httpx
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

SOURCE = "https://hordeopen.com"
SOURCE_URL = f"{SOURCE}/api/status"
State = Literal["unknown", "locked", "open"]
Event = Literal[
    "STATUS", "HORDE_OPEN", "HORDE_LOCKED", "SOURCE_UNAVAILABLE", "SOURCE_RESTORED", "HEARTBEAT"
]
logger = logging.getLogger(__name__)


class UpstreamStatus(BaseModel):
    # JSON timestamps must be strings. Null is valid for an absent historical transition.
    model_config = ConfigDict(strict=True)

    state: Literal["locked", "open"]
    state_changed_at: AwareDatetime = Field(alias="at")
    last_open: AwareDatetime | None = Field(alias="lastOpen")
    last_lock: AwareDatetime | None = Field(alias="lastLock")
    generated_at: AwareDatetime = Field(alias="generatedAt")

    @field_validator("state_changed_at", "last_open", "last_lock", "generated_at")
    @classmethod
    def as_utc(cls, value: datetime | None) -> datetime | None:
        return value.astimezone(UTC) if value is not None else None


class Status(BaseModel):
    region: Literal["EU"] = "EU"
    realm_type: Literal["PVP"] = "PVP"
    state: State = "unknown"
    state_changed_at: AwareDatetime | None = None
    last_open: AwareDatetime | None = None
    last_lock: AwareDatetime | None = None
    generated_at: AwareDatetime | None = None
    last_checked_at: AwareDatetime | None = None
    source_available: bool
    stale: bool
    source: str = SOURCE


class Message(Status):
    event: Event
    event_id: str | None = None
    timestamp: AwareDatetime


class Health(BaseModel):
    status: Literal["ok"] = "ok"
    source_available: bool
    stale: bool
    source: str = SOURCE


def retry_after_seconds(response: httpx.Response, now: datetime) -> float:
    value = response.headers.get("Retry-After", "").strip()
    if not value:
        return 0
    try:
        if value.isascii() and value.isdecimal():
            delay = float(value)
            return delay if math.isfinite(delay) else 0
        retry_at = parsedate_to_datetime(value)
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=UTC)
        return max(0, (retry_at - now).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return 0


class Monitor:
    def __init__(self, interval: float, stale_after: float):
        self.interval = interval
        self.stale_after = timedelta(seconds=stale_after)
        self.latest: UpstreamStatus | None = None
        self.last_checked_at: datetime | None = None
        self.source_available: bool | None = None
        self.last_fresh_state: State = "unknown"
        self.failures = 0
        self.clients: set[asyncio.Queue[Message | None]] = set()

    def status(self, now: datetime) -> Status:
        previous = self.latest.model_dump() if self.latest is not None else {}
        stale = (
            not self.source_available
            or self.latest is None
            or self.last_checked_at is None
            or now - self.last_checked_at >= self.stale_after
            or now - self.latest.generated_at >= self.stale_after
        )
        return Status(**previous, source_available=bool(self.source_available),
                      stale=stale, last_checked_at=self.last_checked_at)

    def message(self, event: Event) -> Message:
        now = datetime.now(UTC)
        status = self.status(now)
        event_id = None
        if status.last_open is not None and (status.state == "open" or event == "HORDE_LOCKED"):
            event_id = status.last_open.isoformat().replace("+00:00", "Z")
        return Message(**status.model_dump(), event=event, event_id=event_id, timestamp=now)

    def broadcast(self, event: Event) -> None:
        message = self.message(event)
        for queue in self.clients:
            if queue.full():
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(None)
            else:
                queue.put_nowait(message)

    async def heartbeat(self) -> None:
        while True:
            await asyncio.sleep(15)
            self.broadcast("HEARTBEAT")

    async def run(self, client: httpx.AsyncClient) -> None:
        while True:
            await asyncio.sleep(await self.poll(client))

    async def poll(self, client: httpx.AsyncClient) -> float:
        retry_after = 0.0
        try:
            async with asyncio.timeout(10):
                response = await client.get(SOURCE_URL, headers={"Cache-Control": "no-cache"})
            if response.status_code == 429:
                retry_after = retry_after_seconds(response, datetime.now(UTC))
            response.raise_for_status()
            payload = response.json()
            ruleset = payload["rulesets"]["eu-pvp"]
            # Use JSON-mode validation for a strict wire schema with ISO datetime strings.
            current = UpstreamStatus.model_validate_json(
                json.dumps({**ruleset, "generatedAt": payload["generatedAt"]})
            )
            if current.state == "open" and current.last_open is None:
                raise ValueError("missing opening identifier")
            if self.latest and current.generated_at < self.latest.generated_at:
                raise ValueError("source timestamp moved backwards")
        except (httpx.HTTPError, TimeoutError, ValueError, KeyError, TypeError) as error:
            previous_availability = self.source_available
            self.source_available = False
            self.failures += 1
            ceiling = max(self.interval, 60)
            delay = max(min(ceiling, self.interval * (2 ** min(self.failures - 1, 16))), retry_after)
            if previous_availability is not False:
                reason = (
                    f"HTTP {error.response.status_code}" if isinstance(error, httpx.HTTPStatusError)
                    else type(error).__name__
                )
                logger.warning("HordeOpen unavailable (%s); retry in %g seconds", reason, delay)
                self.broadcast("SOURCE_UNAVAILABLE")
            return delay

        self.latest = current
        self.last_checked_at = datetime.now(UTC)
        previous_availability = self.source_available
        self.source_available = True
        self.failures = 0
        if previous_availability is False:
            logger.info("HordeOpen restored")
            self.broadcast("SOURCE_RESTORED")
        if not self.status(self.last_checked_at).stale:
            previous_state = self.last_fresh_state
            self.last_fresh_state = current.state
            if previous_state == "unknown":
                self.broadcast("STATUS")
            elif previous_state == "locked" and current.state == "open":
                self.broadcast("HORDE_OPEN")
            elif previous_state == "open" and current.state == "locked":
                self.broadcast("HORDE_LOCKED")
        return self.interval
