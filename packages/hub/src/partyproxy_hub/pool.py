"""Multi-Runner connection pool, per-Runner serialization, pacing, and failover."""

import asyncio
import random
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol

from fastapi import WebSocketDisconnect
from libsh.logging import get_logger
from partyproxy_protocol import (
  MS_PER_SECOND,
  FetchDispatchMessage,
  FetchErrorCode,
  FetchErrorMessage,
  FetchResultMessage,
  RunnerToHubMessage,
  extract_domain,
)

from partyproxy_hub.config import CooldownConfig

LOGGER = get_logger(__name__)
STALE_RUNNER_CLOSE_CODE = 4001
STALE_RUNNER_CLOSE_REASON = "Replaced by a newer connection with the same runner_id"
FETCH_ID_HEX_LENGTH = 12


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
  """Minimal async transport contract satisfied by FastAPI WebSocket."""

  async def send_text(self, data: str) -> None: ...

  async def close(self, code: int = ..., reason: str | None = ...) -> None: ...


@dataclass(frozen=True)
class InflightFetch:
  """Active Fetch identity and completion future owned by a busy RunnerSlot."""

  fetch_id: str
  future: asyncio.Future[FetchResultMessage]


@dataclass
class RunnerSlot:
  """Connection state, active Fetch, and cooldown schedule for one Runner."""

  runner_id: str
  transport: RunnerTransport
  busy: bool = False
  last_fetch_completed_at: float = 0.0
  domain_ready_at: dict[str, float] = field(default_factory=dict)
  global_ready_at: float = 0.0
  inflight: InflightFetch | None = None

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
    self._availability = asyncio.Condition()

  def connected_runner_ids(self) -> list[str]:
    """Return sorted IDs of all currently connected Runners."""
    return sorted(self._slots)

  async def register(self, runner_id: str, transport: RunnerTransport) -> RunnerSlot:
    """Register a Runner, replacing and closing any stale socket for the same runner_id."""
    async with self._availability:
      previous = self._slots.get(runner_id)
      slot = RunnerSlot(runner_id=runner_id, transport=transport)
      self._slots[runner_id] = slot
      self._availability.notify_all()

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

  async def unregister(self, runner_id: str, transport: RunnerTransport) -> None:
    """Remove a Runner only if its current transport matches the disconnecting socket."""
    async with self._availability:
      current = self._slots.get(runner_id)
      if current is None or current.transport is not transport:
        return

      del self._slots[runner_id]
      self._fail_inflight(current, RunnerDisconnectedError(f"Runner {runner_id} disconnected"))
      self._availability.notify_all()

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

    domain = extract_domain(url)
    deadline = self._clock() + (max_timeout_ms / MS_PER_SECOND)
    excluded: set[str] = set()

    while True:
      slot = await self._claim_runner(domain, excluded, deadline)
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

  async def _claim_runner(self, domain: str, excluded: set[str], deadline: float) -> RunnerSlot:
    async with self._availability:
      while True:
        candidates = [slot for rid, slot in self._slots.items() if rid not in excluded]
        if not candidates:
          if excluded:
            raise RunnerDisconnectedError("Assigned Runner disconnected and no fallback is connected")
          raise NoRunnersConnectedError("No Runners are connected to the Hub")

        idle = [slot for slot in candidates if not slot.busy]
        if idle:
          chosen = min(
            idle,
            key=lambda s: (s.ready_at(domain), s.last_fetch_completed_at, s.runner_id),
          )
          chosen.busy = True
          return chosen

        remaining = deadline - self._clock()
        if remaining <= 0:
          raise FetchTimeoutError("Fetch deadline expired while waiting for an idle Runner")

        try:
          await asyncio.wait_for(self._availability.wait(), timeout=remaining)
        except TimeoutError as exc:
          raise FetchTimeoutError("Fetch deadline expired while waiting for an idle Runner") from exc

  async def _run_on_slot(
    self,
    slot: RunnerSlot,
    url: str,
    domain: str,
    deadline: float,
  ) -> FetchResultMessage:
    try:
      await self._wait_for_cooldown(slot, domain, deadline)
      if self._slots.get(slot.runner_id) is not slot:
        raise RunnerDisconnectedError(f"Runner {slot.runner_id} disconnected during cooldown")

      remaining_ms = int((deadline - self._clock()) * MS_PER_SECOND)
      if remaining_ms <= 0:
        raise FetchTimeoutError("Fetch deadline expired before dispatch")

      fetch_id = uuid.uuid4().hex[:FETCH_ID_HEX_LENGTH]
      future: asyncio.Future[FetchResultMessage] = asyncio.get_running_loop().create_future()
      slot.inflight = InflightFetch(fetch_id=fetch_id, future=future)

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
        return await asyncio.wait_for(future, timeout=remaining_ms / MS_PER_SECOND)
      except TimeoutError as exc:
        raise FetchTimeoutError(f"Fetch {fetch_id} timed out after {remaining_ms}ms") from exc
      except (ConnectionError, RuntimeError, WebSocketDisconnect) as exc:
        if isinstance(exc, (FetchRemoteError, RunnerDisconnectedError)):
          raise
        raise RunnerDisconnectedError(f"Runner {slot.runner_id} transport failed: {exc}") from exc
    finally:
      await self._release_slot(slot, domain)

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

  async def _release_slot(self, slot: RunnerSlot, domain: str) -> None:
    async with self._availability:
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
      slot.inflight = None
      slot.last_fetch_completed_at = completed_at
      slot.domain_ready_at[domain] = completed_at + same_domain_wait
      slot.global_ready_at = completed_at + cross_domain_wait
      self._availability.notify_all()

  def _resolve_inflight(self, slot: RunnerSlot, result: FetchResultMessage) -> None:
    if slot.inflight is None or slot.inflight.fetch_id != result.fetch_id:
      LOGGER.warning(
        "Ignoring unexpected FetchResultMessage.",
        runner_id=slot.runner_id,
        fetch_id=result.fetch_id,
      )
      return

    if not slot.inflight.future.done():
      slot.inflight.future.set_result(result)

  def _fail_inflight(
    self,
    slot: RunnerSlot,
    error: Exception,
    expected_fetch_id: str | None = None,
  ) -> None:
    if slot.inflight is None:
      return

    if expected_fetch_id is not None and slot.inflight.fetch_id != expected_fetch_id:
      return

    if not slot.inflight.future.done():
      slot.inflight.future.set_exception(error)
