"""Outbound WebSocket client connecting a Runner to the PartyProxy Hub."""

import asyncio
from contextlib import suppress

import websockets
from libsh.logging import get_logger
from partyproxy_protocol import (
  FetchChallengeNoticeMessage,
  FetchDispatchMessage,
  FetchErrorCode,
  FetchErrorMessage,
  HubRegisteredMessage,
  PingMessage,
  PongMessage,
  RunnerRegisterMessage,
  parse_hub_message,
)
from pydantic import ValidationError
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import WebSocketException

from partyproxy_runner.camou import CamouBrowser, CamouCommandError
from partyproxy_runner.config import RunnerConfig
from partyproxy_runner.executor import ChallengeTimeoutError, FetchExecutor

LOGGER = get_logger(__name__)


class RunnerClient:
  """Maintains a persistent WebSocket to the Hub and runs assigned Fetches."""

  def __init__(
    self,
    config: RunnerConfig,
    browser: CamouBrowser,
    executor: FetchExecutor,
  ) -> None:
    self._config = config
    self._browser = browser
    self._executor = executor

  async def run_forever(self) -> None:
    """Connect to the Hub and reconnect with exponential backoff on disconnect."""
    backoff_s = self._config.reconnect_base_s
    headers = {"Authorization": f"Bearer {self._config.token}"}

    while True:
      try:
        LOGGER.info(
          "Connecting Runner to Hub.",
          hub_url=self._config.hub_url,
          runner_id=self._config.runner_id,
        )
        async with websockets.connect(self._config.hub_url, additional_headers=headers) as ws:
          backoff_s = self._config.reconnect_base_s
          await self._run_connection(ws)
      except asyncio.CancelledError:
        raise
      except (OSError, WebSocketException, ValidationError, TypeError) as exc:
        LOGGER.warning(
          "Runner connection to Hub dropped; scheduling reconnect.",
          runner_id=self._config.runner_id,
          error=str(exc),
          retry_in_s=backoff_s,
        )
        await asyncio.sleep(backoff_s)
        backoff_s = min(backoff_s * 2.0, self._config.reconnect_max_s)

  async def _run_connection(self, ws: ClientConnection) -> None:
    register = RunnerRegisterMessage(runner_id=self._config.runner_id)
    await ws.send(register.model_dump_json())

    raw_ack = await ws.recv()
    ack = parse_hub_message(str(raw_ack))
    if not isinstance(ack, HubRegisteredMessage):
      raise TypeError(f"Expected registered handshake from Hub, got {ack.type}")

    LOGGER.info("Runner registered with Hub.", runner_id=ack.runner_id)
    keepalive_task = asyncio.create_task(self._keepalive_loop())
    try:
      async for raw_frame in ws:
        await self._handle_frame(ws, str(raw_frame))
    finally:
      keepalive_task.cancel()
      with suppress(asyncio.CancelledError):
        await keepalive_task

  async def _handle_frame(self, ws: ClientConnection, raw_frame: str) -> None:
    message = parse_hub_message(raw_frame)
    if isinstance(message, PingMessage):
      await ws.send(PongMessage().model_dump_json())
      return

    if not isinstance(message, FetchDispatchMessage):
      return

    async def _notify_hub_challenge(domain: str) -> None:
      notice = FetchChallengeNoticeMessage(fetch_id=message.fetch_id, domain=domain)
      await ws.send(notice.model_dump_json())

    try:
      result = await self._executor.execute(message, on_challenge=_notify_hub_challenge)
    except ChallengeTimeoutError as exc:
      error = FetchErrorMessage(
        fetch_id=message.fetch_id,
        code=FetchErrorCode.CHALLENGE_TIMEOUT,
        detail=str(exc),
      )
      await ws.send(error.model_dump_json())
      return
    except CamouCommandError as exc:
      LOGGER.error("Camoufox command failed during Fetch.", fetch_id=message.fetch_id, error=str(exc))
      error = FetchErrorMessage(
        fetch_id=message.fetch_id,
        code=FetchErrorCode.BROWSER_ERROR,
        detail=str(exc),
      )
      await ws.send(error.model_dump_json())
      return

    await ws.send(result.model_dump_json())

  async def _keepalive_loop(self) -> None:
    while True:
      await asyncio.sleep(self._config.keepalive_interval_s)
      if not self._browser.session_started:
        continue

      try:
        current_url = await self._browser.url()
        LOGGER.debug(
          "Sent Camoufox session keep-alive heartbeat.",
          session=self._config.session,
          url=current_url,
        )
      except CamouCommandError as exc:
        LOGGER.warning("Camoufox keep-alive heartbeat failed.", error=str(exc))
