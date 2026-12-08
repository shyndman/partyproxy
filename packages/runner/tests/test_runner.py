"""Unit tests for the PartyProxy Runner."""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import pytest
from partyproxy_protocol import (
  FetchDispatchMessage,
  FetchErrorCode,
  FetchErrorMessage,
  FetchResultMessage,
  HubRegisteredMessage,
  RunnerRegisterMessage,
  parse_runner_message,
)
from partyproxy_runner import client as runner_client_module
from partyproxy_runner.camou import CamouCommandError, OpenPageResult, parse_camou_response
from partyproxy_runner.challenge import CloudflareTitleDetector
from partyproxy_runner.client import HandshakeError, RunnerClient
from partyproxy_runner.config import RunnerConfig
from partyproxy_runner.executor import ChallengeTimeoutError, FetchExecutor


@dataclass
class FakeBrowser:
  """In-memory CamouBrowser stub for testing Fetch execution."""

  titles: list[str]
  final_url: str = "https://1337x.to/sort-search/children%20of%20men/time/desc/1/"
  html: str = "<html><body>results</body></html>"
  user_agent: str = "Mozilla/5.0 Camoufox"
  opened_urls: list[str] = field(default_factory=list)
  url_calls: int = 0
  _session_started: bool = False

  @property
  def session_started(self) -> bool:
    return self._session_started

  async def open(self, url: str) -> OpenPageResult:
    self._session_started = True
    self.opened_urls.append(url)
    first_title = self.titles.pop(0) if len(self.titles) > 1 else self.titles[0]
    return OpenPageResult(url=url, title=first_title)

  async def title(self) -> str:
    if len(self.titles) > 1:
      return self.titles.pop(0)
    return self.titles[0]

  async def url(self) -> str:
    self.url_calls += 1
    return self.final_url

  async def eval_str(self, expression: str) -> str:
    if "outerHTML" in expression:
      return self.html
    return self.user_agent


@dataclass
class FakeNotifier:
  """Records Operator Challenge notifications."""

  notifications: list[tuple[str, str]] = field(default_factory=list)

  async def notify_challenge(self, domain: str, url: str) -> None:
    self.notifications.append((domain, url))


@dataclass
class FakeHubSocket:
  """In-memory HubSocket serving scripted inbound frames."""

  handshake_reply: str
  inbound_frames: list[str] = field(default_factory=list)
  sent: list[str] = field(default_factory=list)
  hold_open_s: float = 0.0

  async def send(self, message: str) -> None:
    self.sent.append(message)

  async def recv(self) -> str:
    return self.handshake_reply

  async def __aiter__(self) -> AsyncIterator[str]:
    for frame in self.inbound_frames:
      yield frame

    if self.hold_open_s > 0:
      await asyncio.sleep(self.hold_open_s)


def test_parse_camou_response_handles_ok_and_error() -> None:
  ok = parse_camou_response(
    '{"id": "r1", "success": true, "data": {"url": "https://1337x.to/", "title": "1337x"}}'
  )
  assert ok.url == "https://1337x.to/"
  assert ok.title == "1337x"

  with pytest.raises(CamouCommandError, match="session not found"):
    parse_camou_response('{"id": "r1", "success": false, "error": "session not found"}')


async def test_executor_returns_html_immediately_when_no_challenge() -> None:
  browser = FakeBrowser(titles=["1337x Search"])
  notifier = FakeNotifier()
  executor = FetchExecutor(
    browser=browser,
    detector=CloudflareTitleDetector(),
    notifier=notifier,
    poll_interval_s=0.001,
  )

  dispatch = FetchDispatchMessage(
    fetch_id="fetch-1",
    url="https://1337x.to/sort-search/children%20of%20men/time/desc/1/",
    max_timeout_ms=5_000,
  )
  result = await executor.execute(dispatch)

  assert result.fetch_id == "fetch-1"
  assert result.status == 200
  assert result.html == "<html><body>results</body></html>"
  assert result.user_agent == "Mozilla/5.0 Camoufox"
  assert notifier.notifications == []


async def test_executor_notifies_operator_and_waits_for_challenge_clearance() -> None:
  browser = FakeBrowser(titles=["Just a moment...", "Just a moment...", "1337x Search"])
  notifier = FakeNotifier()
  executor = FetchExecutor(
    browser=browser,
    detector=CloudflareTitleDetector(),
    notifier=notifier,
    poll_interval_s=0.001,
  )
  dispatch = FetchDispatchMessage(
    fetch_id="fetch-2",
    url="https://1337x.to/sort-search/children%20of%20men/time/desc/1/",
    max_timeout_ms=5_000,
  )

  result = await executor.execute(dispatch)

  assert result.html == "<html><body>results</body></html>"
  assert notifier.notifications == [
    ("1337x.to", "https://1337x.to/sort-search/children%20of%20men/time/desc/1/")
  ]


async def test_executor_raises_challenge_timeout_when_deadline_expires() -> None:
  browser = FakeBrowser(titles=["Just a moment..."])
  notifier = FakeNotifier()
  executor = FetchExecutor(
    browser=browser,
    detector=CloudflareTitleDetector(),
    notifier=notifier,
    poll_interval_s=0.005,
  )
  dispatch = FetchDispatchMessage(
    fetch_id="fetch-3",
    url="https://1337x.to/",
    max_timeout_ms=20,
  )

  with pytest.raises(ChallengeTimeoutError):
    await executor.execute(dispatch)


async def test_runner_client_registers_executes_fetch_and_sends_keepalive() -> None:
  browser = FakeBrowser(titles=["1337x Search"])
  notifier = FakeNotifier()
  config = RunnerConfig(
    runner_id="scott-laptop",
    token="secret",
    keepalive_interval_s=0.01,
  )
  executor = FetchExecutor(
    browser=browser,
    detector=CloudflareTitleDetector(),
    notifier=notifier,
    poll_interval_s=0.001,
  )
  client = RunnerClient(config=config, browser=browser, executor=executor)

  dispatch = FetchDispatchMessage(
    fetch_id="fetch-ws-1",
    url="https://1337x.to/",
    max_timeout_ms=5_000,
  )
  socket = FakeHubSocket(
    handshake_reply=HubRegisteredMessage(runner_id="scott-laptop").model_dump_json(),
    inbound_frames=[dispatch.model_dump_json()],
    hold_open_s=0.035,
  )

  await client._run_connection(socket)

  assert len(socket.sent) == 2
  assert parse_runner_message(socket.sent[0]) == RunnerRegisterMessage(runner_id="scott-laptop")
  result = parse_runner_message(socket.sent[1])
  assert isinstance(result, FetchResultMessage)
  assert result.fetch_id == "fetch-ws-1"
  assert browser.url_calls >= 2  # 1 during Fetch + >=1 keep-alive heartbeat


async def test_runner_client_reports_challenge_timeout_error_frame() -> None:
  browser = FakeBrowser(titles=["Just a moment..."])
  notifier = FakeNotifier()
  config = RunnerConfig(runner_id="scott-laptop", token="secret")
  executor = FetchExecutor(
    browser=browser,
    detector=CloudflareTitleDetector(),
    notifier=notifier,
    poll_interval_s=0.005,
  )
  client = RunnerClient(config=config, browser=browser, executor=executor)
  dispatch = FetchDispatchMessage(fetch_id="fetch-to", url="https://1337x.to/", max_timeout_ms=15)
  socket = FakeHubSocket(
    handshake_reply=HubRegisteredMessage(runner_id="scott-laptop").model_dump_json(),
    inbound_frames=[dispatch.model_dump_json()],
  )

  await client._run_connection(socket)

  error_msg = parse_runner_message(socket.sent[1])
  assert isinstance(error_msg, FetchErrorMessage)
  assert error_msg.code is FetchErrorCode.CHALLENGE_TIMEOUT


async def test_runner_client_rejects_unexpected_handshake() -> None:
  browser = FakeBrowser(titles=["1337x"])
  config = RunnerConfig(runner_id="scott-laptop", token="secret")
  executor = FetchExecutor(browser=browser, detector=CloudflareTitleDetector(), notifier=FakeNotifier())
  client = RunnerClient(config=config, browser=browser, executor=executor)
  bad_socket = FakeHubSocket(
    handshake_reply=FetchDispatchMessage(
      fetch_id="bad",
      url="https://1337x.to/",
      max_timeout_ms=1_000,
    ).model_dump_json()
  )

  with pytest.raises(HandshakeError):
    await client._run_connection(bad_socket)


async def test_runner_client_backs_off_after_clean_server_close(
  monkeypatch: pytest.MonkeyPatch,
) -> None:
  browser = FakeBrowser(titles=["1337x"])
  config = RunnerConfig(
    runner_id="scott-laptop",
    token="secret",
    reconnect_base_s=0.02,
    reconnect_max_s=0.1,
  )
  executor = FetchExecutor(browser=browser, detector=CloudflareTitleDetector(), notifier=FakeNotifier())
  client = RunnerClient(config=config, browser=browser, executor=executor)

  connect_times: list[float] = []
  attempts = 0

  @asynccontextmanager
  async def _fake_connect(
    _url: str,
    additional_headers: dict[str, str],
  ) -> AsyncGenerator[FakeHubSocket]:
    nonlocal attempts
    assert additional_headers == {"Authorization": "Bearer secret"}
    connect_times.append(asyncio.get_running_loop().time())
    attempts += 1
    if attempts > 2:
      raise asyncio.CancelledError

    yield FakeHubSocket(handshake_reply=HubRegisteredMessage(runner_id="scott-laptop").model_dump_json())

  monkeypatch.setattr(runner_client_module.websockets, "connect", _fake_connect)

  with pytest.raises(asyncio.CancelledError):
    await client.run_forever()

  assert len(connect_times) == 3
  assert connect_times[1] - connect_times[0] >= 0.015
  assert connect_times[2] - connect_times[1] >= 0.015
