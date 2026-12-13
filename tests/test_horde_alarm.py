import asyncio
import time
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import httpx
import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from horde_alarm.main import Settings, create_app
from horde_alarm.monitor import SOURCE_URL, Monitor

TOKEN = "mock-token" * 4
AUTH = {"Authorization": f"Bearer {TOKEN}"}


def upstream(state: str = "locked", age: int = 0) -> dict:
    checked = datetime.now(UTC) - timedelta(seconds=age)
    opened = (checked - timedelta(minutes=10)).isoformat()
    locked = (checked - timedelta(minutes=1)).isoformat()
    return {
        "generatedAt": checked.isoformat(),
        "rulesets": {
            "eu-pvp": {
                "state": state,
                "at": opened if state == "open" else locked,
                "lastOpen": opened,
                "lastLock": locked,
                "pending": {"state": "open"},
            },
            "us-pvp": {"state": "open"},
        },
    }


def mock_responses(*responses):
    responses = iter(responses)

    def handler(request):
        assert request.method == "GET"
        assert str(request.url) == SOURCE_URL
        response = next(responses)
        if isinstance(response, httpx.RequestError):
            raise response
        return response

    return httpx.MockTransport(handler)


def events(queue):
    result = []
    while not queue.empty():
        result.append(queue.get_nowait())
    return result


def test_initial_and_both_transitions_without_duplicates():
    locked, opened = upstream(), upstream("open")
    locked_again = upstream()
    locked_again["rulesets"]["eu-pvp"]["lastOpen"] = opened["rulesets"]["eu-pvp"]["lastOpen"]
    transport = mock_responses(
        *(httpx.Response(200, json=body) for body in (locked, opened, opened, locked_again, locked_again))
    )

    async def scenario():
        monitor = Monitor(5, 60)
        queue = asyncio.Queue()
        monitor.clients.add(queue)
        async with httpx.AsyncClient(transport=transport) as client:
            for _ in range(5):
                assert await monitor.poll(client) == 5
        status, opened_event, locked_event = events(queue)
        assert [status.event, opened_event.event, locked_event.event] == [
            "STATUS", "HORDE_OPEN", "HORDE_LOCKED"
        ]
        assert status.state == "locked"
        assert opened_event.state == "open"
        assert opened_event.event_id == opened["rulesets"]["eu-pvp"]["lastOpen"].replace("+00:00", "Z")
        assert locked_event.state == "locked"
        assert locked_event.event_id == opened_event.event_id
        assert monitor.last_checked_at is not None

    asyncio.run(scenario())


@pytest.mark.parametrize("failure", [
    httpx.Response(503),
    httpx.ReadTimeout("mock timeout"),
    httpx.Response(200, content=b"not JSON"),
    httpx.Response(200, json={"rulesets": {}}),
    httpx.Response(200, json={**upstream(), "generatedAt": 123}),
])
def test_failure_retains_state_and_recovers(failure):
    async def scenario():
        monitor = Monitor(5, 60)
        queue = asyncio.Queue()
        monitor.clients.add(queue)
        transport = mock_responses(
            httpx.Response(200, json=upstream("open")),
            failure,
            httpx.Response(503),
            httpx.Response(200, json=upstream()),
            httpx.Response(503),
        )
        async with httpx.AsyncClient(transport=transport) as client:
            assert await monitor.poll(client) == 5
            first_check = monitor.last_checked_at
            assert await monitor.poll(client) == 5
            assert await monitor.poll(client) == 10
            status = monitor.status(datetime.now(UTC))
            assert status.state == "open"
            assert status.stale is True
            assert status.source_available is False
            assert status.last_checked_at == first_check
            assert await monitor.poll(client) == 5
            assert await monitor.poll(client) == 5
        assert [message.event for message in events(queue)] == [
            "STATUS", "SOURCE_UNAVAILABLE", "SOURCE_RESTORED", "HORDE_LOCKED", "SOURCE_UNAVAILABLE"
        ]

    asyncio.run(scenario())


@pytest.mark.parametrize(("header", "expected"), [
    ("120", 120), ("1", 5), ("invalid", 5),
    (format_datetime(datetime.now(UTC) + timedelta(hours=1), usegmt=True), None),
])
def test_rate_limit(header, expected):
    async def scenario():
        monitor = Monitor(5, 60)
        async with httpx.AsyncClient(transport=mock_responses(
            httpx.Response(429, headers={"Retry-After": header}),
            httpx.Response(200, json=upstream()),
        )) as client:
            delay = await monitor.poll(client)
            if expected is None:
                assert 3500 < delay <= 3600
            else:
                assert delay == expected
            assert await monitor.poll(client) == 5

    asyncio.run(scenario())


def test_old_source_timestamp_stays_stale():
    async def scenario():
        monitor = Monitor(5, 60)
        async with httpx.AsyncClient(transport=mock_responses(
            httpx.Response(200, json=upstream("open", age=90))
        )) as client:
            await monitor.poll(client)
        status = monitor.status(datetime.now(UTC))
        assert status.source_available
        assert status.stale
        assert monitor.last_fresh_state == "unknown"

    asyncio.run(scenario())


@pytest.fixture
def client():
    app = create_app(
        Settings(token=TOKEN, max_websockets=1),
        httpx.MockTransport(lambda request: httpx.Response(200, json=upstream("open"))),
    )
    with TestClient(app) as client:
        deadline = time.monotonic() + 2
        while client.get("/status", headers=AUTH).json()["state"] == "unknown":
            assert time.monotonic() < deadline
            time.sleep(0.01)
        yield client


@pytest.mark.parametrize("path", ["/health", "/status"])
def test_rest_auth(client, path):
    assert client.get(path).status_code == 401
    assert client.get(path, headers={"Authorization": "Bearer invalid"}).status_code == 401
    assert client.get(f"{path}?token={TOKEN}").status_code == 401
    response = client.get(path, headers=AUTH)
    assert response.status_code == 200
    assert response.json()["source_available"] is True
    assert response.json()["stale"] is False
    assert response.json()["source"] == "https://hordeopen.com"


def test_public_docs_disabled(client):
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert client.get(path).status_code == 404


@pytest.mark.parametrize(("path", "headers"), [
    ("/ws", {}), ("/ws", {"Authorization": "Bearer invalid"}), (f"/ws?token={TOKEN}", {}),
])
def test_websocket_auth(client, path, headers):
    with pytest.raises(WebSocketDisconnect) as error, client.websocket_connect(path, headers=headers):
        pytest.fail("accepted unauthorized client")
    assert error.value.code == 1008


def test_websocket_receives_open_status_and_reconnects(client):
    for _ in range(2):
        with client.websocket_connect("/ws", headers=AUTH) as websocket:
            message = websocket.receive_json()
            assert message["event"] == "STATUS"
            assert message["state"] == "open"
            assert message["event_id"] == message["last_open"]
            assert message["timestamp"].endswith("Z")
            assert message["source_available"]
            assert not message["stale"]
            with pytest.raises(WebSocketDisconnect) as error, client.websocket_connect("/ws", headers=AUTH):
                pytest.fail("accepted above WebSocket connection limit")
            assert error.value.code == 1013
            websocket.close()
            deadline = time.monotonic() + 2
            while client.app.state.monitor.clients:
                assert time.monotonic() < deadline
                time.sleep(0.01)
