"""Executes one Fetch in Camoufox with human-in-the-loop Challenge waiting."""

import asyncio
import time
from collections.abc import Awaitable, Callable
from http import HTTPStatus
from urllib.parse import urlparse

from libsh.logging import get_logger
from partyproxy_protocol import FetchDispatchMessage, FetchResultMessage

from partyproxy_runner.camou import CamouBrowser
from partyproxy_runner.challenge import ChallengeDetector, OperatorNotifier

LOGGER = get_logger(__name__)
HTML_EXPRESSION = "document.documentElement.outerHTML"
USER_AGENT_EXPRESSION = "navigator.userAgent"
MS_PER_SECOND = 1_000.0


class ChallengeTimeoutError(TimeoutError):
  """Raised when a Challenge is still active after the Fetch deadline expires."""


class FetchExecutor:
  """Runs one serialized Fetch through CamouBrowser and waits out any Challenge."""

  def __init__(
    self,
    browser: CamouBrowser,
    detector: ChallengeDetector,
    notifier: OperatorNotifier,
    poll_interval_s: float = 1.0,
    clock: Callable[[], float] = time.monotonic,
  ) -> None:
    self._browser = browser
    self._detector = detector
    self._notifier = notifier
    self._poll_interval_s = poll_interval_s
    self._clock = clock

  async def execute(
    self,
    dispatch: FetchDispatchMessage,
    on_challenge: Callable[[str], Awaitable[None]] | None = None,
  ) -> FetchResultMessage:
    """Open dispatch.url, wait for Operator clearance if challenged, and return HTML."""
    deadline = self._clock() + (dispatch.max_timeout_ms / MS_PER_SECOND)
    domain = (urlparse(dispatch.url).hostname or "").lower()

    LOGGER.info(
      "Opening Fetch URL in Camoufox.",
      fetch_id=dispatch.fetch_id,
      domain=domain,
      url=dispatch.url,
    )
    opened = await self._browser.open(dispatch.url)

    if self._detector.is_challenge(opened.title):
      await self._wait_for_operator_clearance(
        fetch_id=dispatch.fetch_id,
        domain=domain,
        url=dispatch.url,
        deadline=deadline,
        on_challenge=on_challenge,
      )

    final_url = await self._browser.url()
    html = await self._browser.eval_str(HTML_EXPRESSION)
    user_agent = await self._browser.eval_str(USER_AGENT_EXPRESSION)

    LOGGER.info(
      "Extracted Fetch HTML from Camoufox.",
      fetch_id=dispatch.fetch_id,
      final_url=final_url,
      html_bytes=len(html),
    )
    return FetchResultMessage(
      fetch_id=dispatch.fetch_id,
      final_url=final_url or opened.url,
      status=HTTPStatus.OK,
      html=html,
      user_agent=user_agent,
    )

  async def _wait_for_operator_clearance(
    self,
    fetch_id: str,
    domain: str,
    url: str,
    deadline: float,
    on_challenge: Callable[[str], Awaitable[None]] | None,
  ) -> None:
    LOGGER.warning(
      "Challenge detected; waiting for Operator clearance.",
      fetch_id=fetch_id,
      domain=domain,
    )
    if on_challenge is not None:
      await on_challenge(domain)

    await self._notifier.notify_challenge(domain, url)

    while True:
      remaining = deadline - self._clock()
      if remaining <= 0:
        raise ChallengeTimeoutError(f"Challenge on {domain} was not cleared before deadline")

      await asyncio.sleep(min(self._poll_interval_s, remaining))
      current_title = await self._browser.title()
      if not self._detector.is_challenge(current_title):
        LOGGER.info(
          "Challenge cleared by Operator.",
          fetch_id=fetch_id,
          domain=domain,
          title=current_title,
        )
        return
