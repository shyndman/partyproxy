"""WebSocket message models exchanged between Hub and Runner."""

from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, Field, TypeAdapter

RUNNER_ID_MIN_LENGTH = 1
RUNNER_ID_MAX_LENGTH = 64


class FetchErrorCode(StrEnum):
  """Structured failure categories reported by a Runner for a Fetch."""

  CHALLENGE_TIMEOUT = "challenge_timeout"
  BROWSER_ERROR = "browser_error"


class RunnerRegisterMessage(BaseModel):
  """Initial handshake sent by a Runner after opening a WebSocket to the Hub."""

  type: Literal["register"] = "register"
  runner_id: str = Field(min_length=RUNNER_ID_MIN_LENGTH, max_length=RUNNER_ID_MAX_LENGTH)


class HubRegisteredMessage(BaseModel):
  """Acknowledgement sent by the Hub once a Runner is registered."""

  type: Literal["registered"] = "registered"
  runner_id: str


class FetchDispatchMessage(BaseModel):
  """Fetch assignment dispatched from the Hub to one connected Runner."""

  type: Literal["fetch_dispatch"] = "fetch_dispatch"
  fetch_id: str
  url: str
  max_timeout_ms: int


class FetchResultMessage(BaseModel):
  """Successful Fetch payload returned from a Runner to the Hub."""

  type: Literal["fetch_result"] = "fetch_result"
  fetch_id: str
  final_url: str
  status: int
  html: str
  user_agent: str = ""


class FetchErrorMessage(BaseModel):
  """Failed Fetch report returned from a Runner to the Hub."""

  type: Literal["fetch_error"] = "fetch_error"
  fetch_id: str
  code: FetchErrorCode
  detail: str


type RunnerToHubMessage = Annotated[
  RunnerRegisterMessage | FetchResultMessage | FetchErrorMessage,
  Field(discriminator="type"),
]

type HubToRunnerMessage = Annotated[
  HubRegisteredMessage | FetchDispatchMessage,
  Field(discriminator="type"),
]

_RUNNER_MESSAGE_ADAPTER: TypeAdapter[RunnerToHubMessage] = TypeAdapter(RunnerToHubMessage)
_HUB_MESSAGE_ADAPTER: TypeAdapter[HubToRunnerMessage] = TypeAdapter(HubToRunnerMessage)


def parse_runner_message(raw_json: str) -> RunnerToHubMessage:
  """Deserialize one JSON frame received by the Hub from a Runner."""
  return _RUNNER_MESSAGE_ADAPTER.validate_json(raw_json)


def parse_hub_message(raw_json: str) -> HubToRunnerMessage:
  """Deserialize one JSON frame received by a Runner from the Hub."""
  return _HUB_MESSAGE_ADAPTER.validate_json(raw_json)
