"""Shared protocol models, constants, and logging helpers for PartyProxy."""

from urllib.parse import urlparse

from partyproxy_protocol.http import (
  DEFAULT_FETCH_TIMEOUT_MS,
  FetchHttpRequest,
  FetchHttpResponse,
  FetchSolution,
  HealthResponse,
)
from partyproxy_protocol.logging import configure_logging
from partyproxy_protocol.ws import (
  RUNNER_ID_MAX_LENGTH,
  RUNNER_ID_MIN_LENGTH,
  FetchDispatchMessage,
  FetchErrorCode,
  FetchErrorMessage,
  FetchResultMessage,
  HubRegisteredMessage,
  HubToRunnerMessage,
  RunnerRegisterMessage,
  RunnerToHubMessage,
  parse_hub_message,
  parse_runner_message,
)

PARTYPROXY_TOKEN_ENV = "PARTYPROXY_TOKEN"
BEARER_PREFIX = "Bearer "
MS_PER_SECOND = 1_000.0


def extract_domain(url: str) -> str:
  """Return the normalized lowercase hostname for a Fetch URL."""
  return (urlparse(url).hostname or "").lower()


__all__ = [
  "BEARER_PREFIX",
  "DEFAULT_FETCH_TIMEOUT_MS",
  "MS_PER_SECOND",
  "PARTYPROXY_TOKEN_ENV",
  "RUNNER_ID_MAX_LENGTH",
  "RUNNER_ID_MIN_LENGTH",
  "FetchDispatchMessage",
  "FetchErrorCode",
  "FetchErrorMessage",
  "FetchHttpRequest",
  "FetchHttpResponse",
  "FetchResultMessage",
  "FetchSolution",
  "HealthResponse",
  "HubRegisteredMessage",
  "HubToRunnerMessage",
  "RunnerRegisterMessage",
  "RunnerToHubMessage",
  "configure_logging",
  "extract_domain",
  "parse_hub_message",
  "parse_runner_message",
]
