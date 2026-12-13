import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from secrets import compare_digest

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request, Response, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field, SecretStr
from starlette.requests import HTTPConnection

from .monitor import Health, Message, Monitor, Status


class Settings(BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)

    token: SecretStr = Field(min_length=32)
    poll_interval: float = Field(default=5, gt=0, le=86_400)
    stale_after: float = Field(default=60, gt=0, le=31_536_000)
    max_websockets: int = Field(default=32, ge=1)

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            token=os.environ.get("HORDE_ALARM_TOKEN", ""),
            poll_interval=os.environ.get("POLL_INTERVAL_SECONDS", "5"),
            stale_after=os.environ.get("STALE_AFTER_SECONDS", "60"),
            max_websockets=os.environ.get("MAX_WEBSOCKET_CONNECTIONS", "32"),
        )


def authorized(connection: HTTPConnection) -> bool:
    values = connection.headers.getlist("authorization")
    if len(values) != 1:
        return False
    scheme, _, credentials = values[0].partition(" ")
    token = connection.app.state.settings.token.get_secret_value()
    return scheme.lower() == "bearer" and compare_digest(credentials.encode(), token.encode())


def require_token(request: Request) -> None:
    if not authorized(request):
        raise HTTPException(401, "Invalid bearer token", headers={"WWW-Authenticate": "Bearer"})


async def send_messages(websocket: WebSocket, queue: asyncio.Queue[Message | None]) -> None:
    while True:
        message = await queue.get()
        if message is None:
            await websocket.close(code=1013)
            return
        await asyncio.wait_for(websocket.send_json(message.model_dump(mode="json")), timeout=5)


async def receive_until_disconnect(websocket: WebSocket) -> None:
    while (await websocket.receive())["type"] != "websocket.disconnect":
        pass


def create_app(
    settings: Settings | None = None, transport: httpx.AsyncBaseTransport | None = None
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = settings or Settings.from_env()
        monitor = Monitor(app.state.settings.poll_interval, app.state.settings.stale_after)
        app.state.monitor = monitor
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(5, connect=3), trust_env=False, transport=transport
        ) as client:
            tasks = [asyncio.create_task(monitor.run(client)), asyncio.create_task(monitor.heartbeat())]
            try:
                yield
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/health", response_model=Health, dependencies=[Depends(require_token)])
    async def health(request: Request, response: Response) -> Health:
        response.headers["Cache-Control"] = "no-store"
        status = request.app.state.monitor.status(datetime.now(UTC))
        return Health(source_available=status.source_available, stale=status.stale)

    @app.get("/status", response_model=Status, dependencies=[Depends(require_token)])
    async def status(request: Request, response: Response) -> Status:
        response.headers["Cache-Control"] = "no-store"
        return request.app.state.monitor.status(datetime.now(UTC))

    @app.websocket("/ws")
    async def websocket_endpoint(websocket: WebSocket) -> None:
        if not authorized(websocket):
            await websocket.close(code=1008)
            return

        monitor: Monitor = websocket.app.state.monitor
        if len(monitor.clients) >= websocket.app.state.settings.max_websockets:
            await websocket.close(code=1013)
            return

        queue: asyncio.Queue[Message | None] = asyncio.Queue(maxsize=16)
        # Reserve a slot before any await. The first message precedes concurrent broadcasts.
        queue.put_nowait(monitor.message("STATUS"))
        monitor.clients.add(queue)
        tasks: set[asyncio.Task] = set()
        try:
            await websocket.accept()
            tasks = {
                asyncio.create_task(send_messages(websocket, queue)),
                asyncio.create_task(receive_until_disconnect(websocket)),
            }
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except TimeoutError:
            try:
                await websocket.close(code=1013)
            except (OSError, RuntimeError, WebSocketDisconnect):
                pass
        except (OSError, RuntimeError, WebSocketDisconnect):
            pass
        finally:
            for task in tasks:
                task.cancel()
            try:
                await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                monitor.clients.discard(queue)

    return app


app = create_app()
