"""Byparr/FlareSolverr-compatible HTTP models for the PartyProxy Hub."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, HttpUrl

DEFAULT_FETCH_TIMEOUT_MS = 120_000
MIN_FETCH_TIMEOUT_MS = 1_000


class FetchHttpRequest(BaseModel):
  """Inbound POST /v1 request accepted by the Hub."""

  model_config = ConfigDict(populate_by_name=True)

  cmd: Literal["request.get"] = "request.get"
  url: HttpUrl
  max_timeout_ms: int = Field(
    default=DEFAULT_FETCH_TIMEOUT_MS,
    alias="maxTimeout",
    ge=MIN_FETCH_TIMEOUT_MS,
  )


class FetchSolution(BaseModel):
  """Resolved page payload returned inside a POST /v1 response."""

  url: str
  status: int
  response: str
  user_agent: str = Field(default="", alias="userAgent")
  headers: dict[str, str] = Field(default_factory=dict)

  model_config = ConfigDict(populate_by_name=True)


class FetchHttpResponse(BaseModel):
  """Byparr/FlareSolverr-compatible POST /v1 response body."""

  model_config = ConfigDict(populate_by_name=True)

  status: Literal["ok"] = "ok"
  message: str = "Success"
  start_timestamp: int = Field(alias="startTimestamp")
  end_timestamp: int = Field(alias="endTimestamp")
  solution: FetchSolution


class HealthResponse(BaseModel):
  """Hub readiness and connected Runner summary for GET /health."""

  status: Literal["ok"] = "ok"
  connected_runners: list[str]
