"""Unit and HTTP/WebSocket tests for the PartyProxy Hub."""

import asyncio
from dataclasses import dataclass, field

import pytest
from fastapi.testclient import TestClient
from partyproxy_hub.app import create_app
from partyproxy_hub.config import CooldownConfig, HubConfig
from partyproxy_hub.pool import (
  FetchTimeoutError,
  NoRunnersConnectedError,
  RunnerDisconnectedError,
  RunnerPool,
)
from partyproxy_protocol import (
  FetchDispatchMessage,
  FetchErrorCode,
  FetchErrorMessage,
  FetchResultMessage,
  RunnerRegisterMessage,
  parse_hub_message,
)
from starlette.websockets import WebSocketDisconnect

TEST_TOKEN = "test-partyproxy-token"


@dataclass
class FakeTransport:
  """In-memory RunnerTransport recording outbound frames and close calls."""

  sent: list[str] = field(default_factory=list)
  closed: tuple[int, str] | None = None
  on_send: asyncio.Event = field(default_factory=asyncio.Event)

  async def send_text(self, payload: str) -> None:
    self.sent.append(payload)
    self.on_send.set()

  async def close(self, code: int, reason: str) -> None:
    self.closed = (code, reason)


def test_http_v1_returns_503_immediately_when_no_runners_connected() -> None:
  app = create_app(HubConfig(token=TEST_TOKEN))
  client = TestClient(app)

  health = client.get("/health")
  assert health.status_code == 200
  assert health.json() == {"status": "ok", "connected_runners": []}

  response = client.post("/v1", json={"cmd": "request.get", "url": "https://1337x.to/"})
  assert response.status_code == 503


def test_websocket_rejects_missing_or_invalid_bearer_token() -> None:
  app = create_app(HubConfig(token=TEST_TOKEN))
  client = TestClient(app)

  with (
    pytest.raises(WebSocketDisconnect),
    client.websocket_connect("/ws/runner", headers={"Authorization": "Bearer wrong"}),
  ):
    pass


def test_websocket_registration_and_health_tracking() -> None:
  app = create_app(HubConfig(token=TEST_TOKEN))
  client = TestClient(app)
  headers = {"Authorization": f"Bearer {TEST_TOKEN}"}

  with client.websocket_connect("/ws/runner", headers=headers) as ws:
    ws.send_text(RunnerRegisterMessage(runner_id="scott-laptop").model_dump_json())
    ack = parse_hub_message(ws.receive_text())
    assert ack.type == "registered"
    assert ack.runner_id == "scott-laptop"

    health = client.get("/health")
    assert health.json() == {"status": "ok", "connected_runners": ["scott-laptop"]}

  health_after = client.get("/health")
  assert health_after.json() == {"status": "ok", "connected_runners": []}


async def test_pool_replaces_stale_runner_without_affecting_other_runners() -> None:
  pool = RunnerPool()
  stale = FakeTransport()
  fresh = FakeTransport()
  other = FakeTransport()

  await pool.register("scott-laptop", stale)
  await pool.register("friend-desktop", other)
  await pool.register("scott-laptop", fresh)

  assert stale.closed is not None
  assert other.closed is None
  assert pool.connected_runner_ids() == ["friend-desktop", "scott-laptop"]

  # Unregistering the replaced stale transport must not remove the fresh socket.
  pool.unregister("scott-laptop", stale)
  assert pool.connected_runner_ids() == ["friend-desktop", "scott-laptop"]


async def test_pool_routes_to_idle_second_runner_when_first_is_on_cooldown() -> None:
  now = 100.0
  pool = RunnerPool(
    cooldown=CooldownConfig(
      same_domain_min_s=6.0,
      same_domain_max_s=12.0,
      cross_domain_min_s=2.0,
      cross_domain_max_s=4.0,
    ),
    clock=lambda: now,
    jitter=lambda low, _high: low,
  )
  transport_a = FakeTransport()
  transport_b = FakeTransport()
  await pool.register("runner-a", transport_a)
  await pool.register("runner-b", transport_b)

  async def _respond(runner_id: str, transport: FakeTransport) -> None:
    await transport.on_send.wait()
    dispatch = parse_hub_message(transport.sent[-1])
    assert isinstance(dispatch, FetchDispatchMessage)
    pool.handle_message(
      runner_id,
      FetchResultMessage(
        fetch_id=dispatch.fetch_id,
        final_url=dispatch.url,
        status=200,
        html=f"<html>from {runner_id}</html>",
      ),
    )

  first_task = asyncio.create_task(pool.execute_fetch("https://1337x.to/page1", 10_000))
  await _respond("runner-a", transport_a)
  first_result = await first_task
  assert first_result.html == "<html>from runner-a</html>"

  # Immediately issuing a second Fetch to the same domain routes to runner-b (no cooldown).
  second_task = asyncio.create_task(pool.execute_fetch("https://1337x.to/page2", 10_000))
  await _respond("runner-b", transport_b)
  second_result = await second_task
  assert second_result.html == "<html>from runner-b</html>"


async def test_pool_fails_over_mid_fetch_when_assigned_runner_disconnects() -> None:
  pool = RunnerPool(cooldown=CooldownConfig(same_domain_min_s=0.0, same_domain_max_s=0.0))
  transport_a = FakeTransport()
  transport_b = FakeTransport()
  await pool.register("runner-a", transport_a)
  await pool.register("runner-b", transport_b)

  fetch_task = asyncio.create_task(pool.execute_fetch("https://1337x.to/search", 10_000))
  await transport_a.on_send.wait()

  # Simulate runner-a disconnecting mid-Fetch.
  pool.unregister("runner-a", transport_a)

  # Pool should fail over to runner-b.
  await transport_b.on_send.wait()
  dispatch = parse_hub_message(transport_b.sent[-1])
  assert isinstance(dispatch, FetchDispatchMessage)
  pool.handle_message(
    "runner-b",
    FetchResultMessage(
      fetch_id=dispatch.fetch_id,
      final_url=dispatch.url,
      status=200,
      html="<html>recovered</html>",
    ),
  )

  result = await fetch_task
  assert result.html == "<html>recovered</html>"


async def test_pool_raises_disconnect_error_when_last_runner_drops_mid_fetch() -> None:
  pool = RunnerPool(cooldown=CooldownConfig(same_domain_min_s=0.0, same_domain_max_s=0.0))
  transport_a = FakeTransport()
  await pool.register("runner-a", transport_a)

  fetch_task = asyncio.create_task(pool.execute_fetch("https://1337x.to/search", 10_000))
  await transport_a.on_send.wait()
  pool.unregister("runner-a", transport_a)

  with pytest.raises(RunnerDisconnectedError):
    await fetch_task

  with pytest.raises(NoRunnersConnectedError):
    await pool.execute_fetch("https://1337x.to/search", 10_000)


async def test_pool_maps_challenge_timeout_error_to_fetch_timeout_error() -> None:
  pool = RunnerPool(cooldown=CooldownConfig(same_domain_min_s=0.0, same_domain_max_s=0.0))
  transport_a = FakeTransport()
  await pool.register("runner-a", transport_a)

  fetch_task = asyncio.create_task(pool.execute_fetch("https://1337x.to/search", 10_000))
  await transport_a.on_send.wait()
  dispatch = parse_hub_message(transport_a.sent[-1])
  assert isinstance(dispatch, FetchDispatchMessage)

  pool.handle_message(
    "runner-a",
    FetchErrorMessage(
      fetch_id=dispatch.fetch_id,
      code=FetchErrorCode.CHALLENGE_TIMEOUT,
      detail="Operator did not clear Challenge before deadline",
    ),
  )

  with pytest.raises(FetchTimeoutError):
    await fetch_task
