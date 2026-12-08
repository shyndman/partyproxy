"""Async subprocess wrapper around the camou CLI."""

import asyncio
from dataclasses import dataclass
from typing import Annotated, Literal, Protocol

from libsh.logging import get_logger
from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter

LOGGER = get_logger(__name__)


class CamouCommandError(RuntimeError):
  """Raised when a camou CLI invocation fails or returns an error payload."""


class CamouResponseData(BaseModel):
  """Subset of camou --json response data consumed by PartyProxy."""

  model_config = ConfigDict(extra="allow")

  url: str | None = None
  title: str | None = None
  result: JsonValue = None


class CamouOkResponse(BaseModel):
  """Success envelope emitted by camou --json."""

  id: str
  success: Literal[True]
  data: CamouResponseData | None = None


class CamouErrorResponse(BaseModel):
  """Error envelope emitted by camou --json."""

  id: str
  success: Literal[False]
  error: str


type CamouResponse = Annotated[
  CamouOkResponse | CamouErrorResponse,
  Field(discriminator="success"),
]

_CAMOU_RESPONSE_ADAPTER: TypeAdapter[CamouResponse] = TypeAdapter(CamouResponse)


@dataclass(frozen=True)
class OpenPageResult:
  """Page metadata returned by camou open."""

  url: str
  title: str


class CamouBrowser(Protocol):
  """Browser automation contract implemented by CamouCliBrowser."""

  @property
  def session_started(self) -> bool: ...

  async def open(self, url: str) -> OpenPageResult: ...

  async def title(self) -> str: ...

  async def url(self) -> str: ...

  async def eval_str(self, expression: str) -> str: ...


def parse_camou_response(raw_stdout: str) -> CamouResponseData:
  """Parse a camou --json stdout payload and raise CamouCommandError on failure."""
  response = _CAMOU_RESPONSE_ADAPTER.validate_json(raw_stdout)
  if isinstance(response, CamouErrorResponse):
    raise CamouCommandError(response.error)

  if response.data is None:
    return CamouResponseData()

  return response.data


class CamouCliBrowser:
  """Drives a long-lived headed persistent Camoufox session via the camou CLI."""

  def __init__(self, camou_bin: str, session: str) -> None:
    self._camou_bin = camou_bin
    self._session = session
    self._session_started = False

  @property
  def session_started(self) -> bool:
    """Return True once the lazy Camoufox session has been opened at least once."""
    return self._session_started

  async def open(self, url: str) -> OpenPageResult:
    """Navigate the persistent headed session to url, launching it lazily if needed."""
    data = await self._run(
      "--headed",
      "--persistent",
      "open",
      url,
    )
    self._session_started = True

    return OpenPageResult(
      url=data.url or url,
      title=data.title or "",
    )

  async def title(self) -> str:
    """Return the active tab's current document title."""
    data = await self._run("title")
    return data.title or ""

  async def url(self) -> str:
    """Return the active tab's current URL."""
    data = await self._run("url")
    return data.url or ""

  async def eval_str(self, expression: str) -> str:
    """Evaluate a JavaScript expression in the active tab and return a string result."""
    data = await self._run("eval", expression)
    if data.result is None:
      return ""

    return str(data.result)

  async def _run(self, *args: str) -> CamouResponseData:
    argv = [self._camou_bin, "--session", self._session, "--json", *args]
    LOGGER.debug("Invoking camou CLI.", session=self._session, args=args)

    process = await asyncio.create_subprocess_exec(
      *argv,
      stdout=asyncio.subprocess.PIPE,
      stderr=asyncio.subprocess.PIPE,
    )
    stdout_bytes, stderr_bytes = await process.communicate()
    stdout = stdout_bytes.decode("utf-8", errors="replace").strip()
    stderr = stderr_bytes.decode("utf-8", errors="replace").strip()

    if process.returncode != 0:
      detail = stderr or stdout or f"camou exited with status {process.returncode}"
      raise CamouCommandError(detail)

    return parse_camou_response(stdout)
