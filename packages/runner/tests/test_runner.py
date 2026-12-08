"""Unit tests for the PartyProxy Runner."""

from dataclasses import dataclass, field

import pytest
from partyproxy_protocol import FetchDispatchMessage
from partyproxy_runner.camou import CamouCommandError, OpenPageResult, parse_camou_response
from partyproxy_runner.challenge import CloudflareTitleDetector
from partyproxy_runner.executor import ChallengeTimeoutError, FetchExecutor


@dataclass
class FakeBrowser:
  """In-memory CamouBrowser stub for testing Fetch execution."""

  titles: list[str]
  final_url: str = "https://1337x.to/sort-search/children%20of%20men/time/desc/1/"
  html: str = "<html><body>results</body></html>"
  user_agent: str = "Mozilla/5.0 Camoufox"
  opened_urls: list[str] = field(default_factory=list)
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
  hub_notices: list[str] = []

  async def _on_challenge(domain: str) -> None:
    hub_notices.append(domain)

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

  result = await executor.execute(dispatch, on_challenge=_on_challenge)

  assert result.html == "<html><body>results</body></html>"
  assert hub_notices == ["1337x.to"]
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
