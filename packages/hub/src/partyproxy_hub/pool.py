"""Multi-Runner connection pool, per-Runner serialization, pacing, and failover."""

import asyncio
import random
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol
from urllib.parse import urlparse

from libsh.logging import get_logger
from partyproxy_protocol import (
  FetchChallengeNoticeMessage,
  FetchDispatchMessage,
  FetchErrorCode,
  FetchErrorMessage,
  FetchResultMessage,
  RunnerToHubMessage,
)

from partyproxy_hub.config import CooldownConfig

LOGGER = get_logger(__name__)
STALE_RUNNER_CLOSE_CODE = 4001
STALE_RUNNER_CLOSE_REASON = "Replaced by a newer connection with the same runner_id"
MS_PER_SECOND = 1_000.0


class NoRunnersConnectedError(RuntimeError):
  """Raised when a Fetch arrives and zero Runners are connected to the Hub."""


class RunnerDisconnectedError(RuntimeError):
  """Raised when the assigned Runner disconnects before completing a Fetch."""


class FetchTimeoutError(TimeoutError):
  """Raised when a Fetch exceeds its maxTimeout budget."""


class FetchRemoteError(RuntimeError):
  """Raised when a Runner reports a non-timeout Fetch failure."""

  def __init__(self, code: FetchErrorCode, detail: str) -> None:
    super().__init__(detail)
    self.code = code
    self.detail = detail


class RunnerTransport(Protocol):
  """Minimal async transport contract for a connected Runner socket."""

  async def send_text(self, payload: str) -> None: ...

  async def close(self, code: int, reason: str) -> None: ...


@dataclass
class RunnerSlot:
  """Connection state, serialization lock, and cooldown schedule for one Runner."""

  runner_id: str
  transport: RunnerTransport
  lock: asyncio.Lock = field(default_factory=asyncio.Lock)
  busy: bool = False
  last_fetch_completed_at: float = 0.0
  domain_ready_at: dict[str, float] = field(default_factory=dict)
  global_ready_at: float = 0.0
  inflight_fetch_id: str | None = None
  inflight_future: asyncio.Future[FetchResultMessage] | None = None

  def ready_at(self, domain: str) -> float:
    """Return the earliest monotonic timestamp this Runner can Fetch the given domain."""
    return max(self.global_ready_at, self.domain_ready_at.get(domain, 0.0))


class RunnerPool:
  """Manages connected Runners, per-Runner cooldown pacing, and mid-Fetch failover."""

  def __init__(
    self,
    cooldown: CooldownConfig | None = None,
    clock: Callable[[], float] = time.monotonic,
    jitter: Callable[[float, float], float] = random.uniform,
  ) -> None:
    self._cooldown = cooldown or CooldownConfig()
    self._clock = clock
    self._jitter = jitter
    self._slots: dict[str, RunnerSlot] = {}

  def connected_runner_ids(self) -> list[str]:
    """Return sorted IDs of all currently connected Runners."""
    return sorted(self._slots)

  async def register(self, runner_id: str, transport: RunnerTransport) -> RunnerSlot:
    """Register a Runner, replacing and closing any stale socket for the same runner_id."""
    previous = self._slots.get(runner_id)
    slot = RunnerSlot(runner_id=runner_id, transport=transport)
    self._slots[runner_id] = slot

    if previous is not None:
      LOGGER.info("Replacing stale Runner connection.", runner_id=runner_id)
      self._fail_inflight(previous, RunnerDisconnectedError(f"Runner {runner_id} was replaced"))
      await previous.transport.close(STALE_RUNNER_CLOSE_CODE, STALE_RUNNER_CLOSE_REASON)
    else:
      LOGGER.info(
        "Registered Runner connection.",
        runner_id=runner_id,
        connected_runners=len(self._slots),
      )

    return slot

  def unregister(self, runner_id: str, transport: RunnerTransport) -> None:
    """Remove a Runner only if its current transport matches the disconnecting socket."""
    current = self._slots.get(runner_id)
    if current is None or current.transport is not transport:
      return

    del self._slots[runner_id]
    self._fail_inflight(current, RunnerDisconnectedError(f"Runner {runner_id} disconnected"))

    LOGGER.info(
      "Unregistered Runner connection.",
      runner_id=runner_id,
      connected_runners=len(self._slots),
    )

  def handle_message(self, runner_id: str, message: RunnerToHubMessage) -> None:
    """Route an inbound Runner message to the matching in-flight Fetch."""
    slot = self._slots.get(runner_id)
    if slot is None:
      LOGGER.warning("Ignoring message from unknown Runner.", runner_id=runner_id)
      return

    if isinstance(message, FetchChallengeNoticeMessage):
      LOGGER.info(
        "Runner reported a Challenge requiring Operator action.",
        runner_id=runner_id,
        fetch_id=message.fetch_id,
        domain=message.domain,
      )
      return

    if isinstance(message, FetchResultMessage):
      self._resolve_inflight(slot, message)
      return

    if isinstance(message, FetchErrorMessage):
      error: Exception = (
        FetchTimeoutError(message.detail)
        if message.code is FetchErrorCode.CHALLENGE_TIMEOUT
        else FetchRemoteError(message.code, message.detail)
      )
      self._fail_inflight(slot, error, expected_fetch_id=message.fetch_id)

  async def execute_fetch(self, url: str, max_timeout_ms: int) -> FetchResultMessage:
    """Dispatch a Fetch to the earliest-available Runner, failing over on disconnect."""
    if not self._slots:
      raise NoRunnersConnectedError("No Runners are connected to the Hub")

    domain = _extract_domain(url)
    deadline = self._clock() + (max_timeout_ms / MS_PER_SECOND)
    excluded: set[str] = set()

    while True:
      slot = self._select_runner(domain, excluded)
      if slot is None:
        if excluded:
          raise RunnerDisconnectedError("Assigned Runner disconnected and no fallback is connected")
        raise NoRunnersConnectedError("No Runners are connected to the Hub")

      try:
        return await self._run_on_slot(slot, url, domain, deadline)
      except RunnerDisconnectedError:
        excluded.add(slot.runner_id)
        remaining = deadline - self._clock()
        if remaining <= 0:
          raise FetchTimeoutError("Fetch deadline expired during Runner failover") from None

        LOGGER.warning(
          "Runner disconnected mid-Fetch; attempting failover to another Runner.",
          failed_runner_id=slot.runner_id,
          domain=domain,
          remaining_s=round(remaining, 2),
        )

  def _select_runner(self, domain: str, excluded: set[str]) -> RunnerSlot | None:
    candidates = [slot for rid, slot in self._slots.items() if rid not in excluded]
    if not candidates:
      return None

    return min(
      candidates,
      key=lambda slot: (
        slot.busy,
        slot.ready_at(domain),
        slot.last_fetch_completed_at,
        slot.runner_id,
      ),
    )

  async def _run_on_slot(
    self,
    slot: RunnerSlot,
    url: str,
    domain: str,
    deadline: float,
  ) -> FetchResultMessage:
    async with slot.lock:
      if self._slots.get(slot.runner_id) is not slot:
        raise RunnerDisconnectedError(f"Runner {slot.runner_id} disconnected while queued")

      await self._wait_for_cooldown(slot, domain, deadline)
      remaining_ms = int((deadline - self._clock()) * MS_PER_SECOND)
      if remaining_ms <= 0:
        raise FetchTimeoutError("Fetch deadline expired before dispatch")

      fetch_id = uuid.uuid4().hex[:12]
      future: asyncio.Future[FetchResultMessage] = asyncio.get_running_loop().create_future()
      slot.busy = True
      slot.inflight_fetch_id = fetch_id
      slot.inflight_future = future

      dispatch = FetchDispatchMessage(fetch_id=fetch_id, url=url, max_timeout_ms=remaining_ms)
      LOGGER.info(
        "Dispatching Fetch to Runner.",
        fetch_id=fetch_id,
        runner_id=slot.runner_id,
        domain=domain,
        max_timeout_ms=remaining_ms,
      )

      try:
        await slot.transport.send_text(dispatch.model_dump_json())
        result = await asyncio.wait_for(future, timeout=remaining_ms / MS_PER_SECOND)
      except TimeoutError as exc:
        raise FetchTimeoutError(f"Fetch {fetch_id} timed out after {remaining_ms}ms") from exc
      except (ConnectionError, RuntimeError) as exc:
        if isinstance(exc, (FetchRemoteError, RunnerDisconnectedError)):
          raise
        raise RunnerDisconnectedError(f"Runner {slot.runner_id} transport failed: {exc}") from exc
      finally:
        self._finish_slot(slot, domain)

      return result

  async def _wait_for_cooldown(self, slot: RunnerSlot, domain: str, deadline: float) -> None:
    wait_s = slot.ready_at(domain) - self._clock()
    if wait_s <= 0:
      return

    remaining_s = deadline - self._clock()
    if wait_s >= remaining_s:
      raise FetchTimeoutError("Fetch deadline expired while waiting for Runner cooldown")

    LOGGER.info(
      "Waiting for Runner cooldown before Fetch.",
      runner_id=slot.runner_id,
      domain=domain,
      cooldown_s=round(wait_s, 2),
    )
    await asyncio.sleep(wait_s)

  def _finish_slot(self, slot: RunnerSlot, domain: str) -> None:
    completed_at = self._clock()
    same_domain_wait = self._jitter(
      self._cooldown.same_domain_min_s,
      self._cooldown.same_domain_max_s,
    )
    cross_domain_wait = self._jitter(
      self._cooldown.cross_domain_min_s,
      self._cooldown.cross_domain_max_s,
    )

    slot.busy = False
    slot.inflight_fetch_id = None
    slot.inflight_future = None
    slot.last_fetch_completed_at = completed_at
    slot.domain_ready_at[domain] = completed_at + same_domain_wait
    slot.global_ready_at = completed_at + cross_domain_wait

  def _resolve_inflight(self, slot: RunnerSlot, result: FetchResultMessage) -> None:
    if slot.inflight_fetch_id != result.fetch_id or slot.inflight_future is None:
      LOGGER.warning(
        "Ignoring unexpected FetchResultMessage.",
        runner_id=slot.runner_id,
        fetch_id=result.fetch_id,
      )
      return

    if not slot.inflight_future.done():
      slot.inflight_future.set_result(result)

  def _fail_inflight(
    self,
    slot: RunnerSlot,
    error: Exception,
    expected_fetch_id: str | None = None,
  ) -> None:
    if expected_fetch_id is not None and slot.inflight_fetch_id != expected_fetch_id:
      return

    if slot.inflight_future is not None and not slot.inflight_future.done():
      slot.inflight_future.set_exception(error)


def _extract_domain(url: str) -> str:
  parsed = urlparse(url)
  return (parsed.hostname or "").lower()
