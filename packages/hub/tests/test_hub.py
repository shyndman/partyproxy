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
  closed: tuple[int, str | None] | None = None
  on_send: asyncio.Event = field(default_factory=asyncio.Event)
  fail_send_with: Exception | None = None

  async def send_text(self, data: str) -> None:
    if self.fail_send_with is not None:
      raise self.fail_send_with

    self.sent.append(data)
    self.on_send.set()

  async def close(self, code: int = 1000, reason: str | None = None) -> None:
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

  await pool.unregister("scott-laptop", stale)
  assert pool.connected_runner_ids() == ["friend-desktop", "scott-laptop"]


async def test_pool_marks_cooldown_runner_busy_and_routes_concurrent_fetch_to_idle_runner() -> None:
  pool = RunnerPool(
    cooldown=CooldownConfig(
      same_domain_min_s=0.15,
      same_domain_max_s=0.15,
      cross_domain_min_s=0.0,
      cross_domain_max_s=0.0,
    ),
    jitter=lambda low, _high: low,
  )
  transport_a = FakeTransport()
  await pool.register("runner-a", transport_a)

  first_task = asyncio.create_task(pool.execute_fetch("https://1337x.to/p1", 10_000))
  await transport_a.on_send.wait()
  dispatch_1 = parse_hub_message(transport_a.sent[-1])
  assert isinstance(dispatch_1, FetchDispatchMessage)
  pool.handle_message(
    "runner-a",
    FetchResultMessage(fetch_id=dispatch_1.fetch_id, final_url=dispatch_1.url, status=200, html="1"),
  )
  await first_task
  transport_a.on_send.clear()

  # Second Fetch claims runner-a and enters cooldown sleep; register runner-b mid-cooldown.
  second_task = asyncio.create_task(pool.execute_fetch("https://1337x.to/p2", 10_000))
  await asyncio.sleep(0.02)

  transport_b = FakeTransport()
  await pool.register("runner-b", transport_b)

  # Third Fetch must route to idle runner-b rather than queuing behind runner-a's cooldown.
  third_task = asyncio.create_task(pool.execute_fetch("https://1337x.to/p3", 10_000))
  await transport_b.on_send.wait()
  dispatch_3 = parse_hub_message(transport_b.sent[-1])
  assert isinstance(dispatch_3, FetchDispatchMessage)
  pool.handle_message(
    "runner-b",
    FetchResultMessage(fetch_id=dispatch_3.fetch_id, final_url=dispatch_3.url, status=200, html="3"),
  )
  assert (await third_task).html == "3"

  await transport_a.on_send.wait()
  dispatch_2 = parse_hub_message(transport_a.sent[-1])
  assert isinstance(dispatch_2, FetchDispatchMessage)
  pool.handle_message(
    "runner-a",
    FetchResultMessage(fetch_id=dispatch_2.fetch_id, final_url=dispatch_2.url, status=200, html="2"),
  )
  assert (await second_task).html == "2"


async def test_pool_queued_fetch_takes_whichever_runner_frees_up_first() -> None:
  pool = RunnerPool(
    cooldown=CooldownConfig(
      same_domain_min_s=0.0,
      same_domain_max_s=0.0,
      cross_domain_min_s=0.0,
      cross_domain_max_s=0.0,
    )
  )
  transport_a = FakeTransport()
  transport_b = FakeTransport()
  await pool.register("runner-a", transport_a)
  await pool.register("runner-b", transport_b)

  task_a = asyncio.create_task(pool.execute_fetch("https://1337x.to/a", 10_000))
  await transport_a.on_send.wait()
  task_b = asyncio.create_task(pool.execute_fetch("https://1337x.to/b", 10_000))
  await transport_b.on_send.wait()

  # Both Runners are busy; queue a third Fetch.
  transport_b.on_send.clear()
  task_c = asyncio.create_task(pool.execute_fetch("https://1337x.to/c", 10_000))
  await asyncio.sleep(0.01)

  # Finish runner-b first while runner-a stays blocked; task_c must run on runner-b.
  dispatch_b = parse_hub_message(transport_b.sent[-1])
  assert isinstance(dispatch_b, FetchDispatchMessage)
  pool.handle_message(
    "runner-b",
    FetchResultMessage(fetch_id=dispatch_b.fetch_id, final_url=dispatch_b.url, status=200, html="b"),
  )
  await task_b

  await transport_b.on_send.wait()
  dispatch_c = parse_hub_message(transport_b.sent[-1])
  assert isinstance(dispatch_c, FetchDispatchMessage)
  pool.handle_message(
    "runner-b",
    FetchResultMessage(fetch_id=dispatch_c.fetch_id, final_url=dispatch_c.url, status=200, html="c"),
  )
  assert (await task_c).html == "c"

  dispatch_a = parse_hub_message(transport_a.sent[-1])
  assert isinstance(dispatch_a, FetchDispatchMessage)
  pool.handle_message(
    "runner-a",
    FetchResultMessage(fetch_id=dispatch_a.fetch_id, final_url=dispatch_a.url, status=200, html="a"),
  )
  assert (await task_a).html == "a"


async def test_pool_fails_over_when_send_text_raises_websocket_disconnect() -> None:
  pool = RunnerPool(cooldown=CooldownConfig(same_domain_min_s=0.0, same_domain_max_s=0.0))
  broken_a = FakeTransport(fail_send_with=WebSocketDisconnect(code=1006))
  healthy_b = FakeTransport()
  await pool.register("runner-a", broken_a)
  await pool.register("runner-b", healthy_b)

  fetch_task = asyncio.create_task(pool.execute_fetch("https://1337x.to/search", 10_000))
  await healthy_b.on_send.wait()
  dispatch = parse_hub_message(healthy_b.sent[-1])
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

  assert (await fetch_task).html == "<html>recovered</html>"


async def test_pool_raises_disconnect_error_when_last_runner_drops_mid_fetch() -> None:
  pool = RunnerPool(cooldown=CooldownConfig(same_domain_min_s=0.0, same_domain_max_s=0.0))
  transport_a = FakeTransport()
  await pool.register("runner-a", transport_a)

  fetch_task = asyncio.create_task(pool.execute_fetch("https://1337x.to/search", 10_000))
  await transport_a.on_send.wait()
  await pool.unregister("runner-a", transport_a)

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
