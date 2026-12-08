"""FastAPI application exposing POST /v1, GET /health, and WS /ws/runner."""

import hmac
import time

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, status
from libsh.logging import get_logger
from partyproxy_protocol import (
  FetchHttpRequest,
  FetchHttpResponse,
  FetchSolution,
  HealthResponse,
  HubRegisteredMessage,
  PingMessage,
  PongMessage,
  RunnerRegisterMessage,
  parse_runner_message,
)
from pydantic import ValidationError

from partyproxy_hub.config import HubConfig
from partyproxy_hub.pool import (
  FetchRemoteError,
  FetchTimeoutError,
  NoRunnersConnectedError,
  RunnerDisconnectedError,
  RunnerPool,
)

LOGGER = get_logger(__name__)
BEARER_PREFIX = "Bearer "
WS_UNAUTHORIZED_CODE = 4401
WS_PROTOCOL_ERROR_CODE = 4400
MS_PER_SECOND = 1_000


class _FastApiWebSocketTransport:
  """Adapts FastAPI WebSocket to the RunnerTransport protocol."""

  def __init__(self, websocket: WebSocket) -> None:
    self._websocket = websocket

  async def send_text(self, payload: str) -> None:
    await self._websocket.send_text(payload)

  async def close(self, code: int, reason: str) -> None:
    await self._websocket.close(code=code, reason=reason)


def _is_authorized(websocket: WebSocket, expected_token: str) -> bool:
  header = websocket.headers.get("authorization", "")
  if not header.startswith(BEARER_PREFIX):
    return False

  provided_token = header.removeprefix(BEARER_PREFIX)
  return hmac.compare_digest(provided_token, expected_token)


async def _handle_fetch_v1(
  runner_pool: RunnerPool,
  request: FetchHttpRequest,
) -> FetchHttpResponse:
  start_ms = int(time.time() * MS_PER_SECOND)
  target_url = str(request.url)

  try:
    result = await runner_pool.execute_fetch(target_url, request.max_timeout_ms)
  except NoRunnersConnectedError as exc:
    LOGGER.warning("Rejecting Fetch because no Runners are connected.", url=target_url)
    raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)) from exc
  except FetchTimeoutError as exc:
    LOGGER.warning("Fetch timed out.", url=target_url, detail=str(exc))
    raise HTTPException(status_code=status.HTTP_408_REQUEST_TIMEOUT, detail=str(exc)) from exc
  except (RunnerDisconnectedError, FetchRemoteError) as exc:
    LOGGER.error("Fetch failed on Runner.", url=target_url, detail=str(exc))
    raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc

  end_ms = int(time.time() * MS_PER_SECOND)
  LOGGER.info(
    "Completed Fetch.",
    fetch_id=result.fetch_id,
    url=target_url,
    final_url=result.final_url,
    duration_ms=end_ms - start_ms,
    html_bytes=len(result.html),
  )

  return FetchHttpResponse(
    start_timestamp=start_ms,
    end_timestamp=end_ms,
    solution=FetchSolution(
      url=result.final_url,
      status=result.status,
      response=result.html,
      user_agent=result.user_agent,
    ),
  )


async def _handle_runner_websocket(
  websocket: WebSocket,
  config: HubConfig,
  runner_pool: RunnerPool,
) -> None:
  if not _is_authorized(websocket, config.token):
    LOGGER.warning("Rejecting unauthorized Runner WebSocket connection.")
    await websocket.close(code=WS_UNAUTHORIZED_CODE, reason="Unauthorized")
    return

  await websocket.accept()
  transport = _FastApiWebSocketTransport(websocket)
  runner_id: str | None = None

  try:
    first_message = parse_runner_message(await websocket.receive_text())
    if not isinstance(first_message, RunnerRegisterMessage):
      await websocket.close(code=WS_PROTOCOL_ERROR_CODE, reason="Expected register message")
      return

    runner_id = first_message.runner_id
    await runner_pool.register(runner_id, transport)
    await websocket.send_text(HubRegisteredMessage(runner_id=runner_id).model_dump_json())

    while True:
      message = parse_runner_message(await websocket.receive_text())
      if isinstance(message, PingMessage):
        await websocket.send_text(PongMessage().model_dump_json())
        continue

      runner_pool.handle_message(runner_id, message)
  except ValidationError as exc:
    LOGGER.warning("Closing Runner WebSocket on invalid protocol frame.", detail=str(exc))
    await websocket.close(code=WS_PROTOCOL_ERROR_CODE, reason="Invalid message")
  except WebSocketDisconnect:
    LOGGER.info("Runner WebSocket disconnected.", runner_id=runner_id)
  finally:
    if runner_id is not None:
      runner_pool.unregister(runner_id, transport)


def create_app(config: HubConfig, pool: RunnerPool | None = None) -> FastAPI:
  """Create the PartyProxy Hub FastAPI application."""
  runner_pool = pool or RunnerPool(cooldown=config.cooldown)
  app = FastAPI(title="PartyProxy Hub", version="0.1.0")

  @app.get("/health", response_model=HealthResponse)
  async def health() -> HealthResponse:
    return HealthResponse(connected_runners=runner_pool.connected_runner_ids())

  @app.post("/v1", response_model=FetchHttpResponse, response_model_by_alias=True)
  async def fetch_v1(request: FetchHttpRequest) -> FetchHttpResponse:
    return await _handle_fetch_v1(runner_pool, request)

  @app.websocket("/ws/runner")
  async def runner_websocket(websocket: WebSocket) -> None:
    await _handle_runner_websocket(websocket, config, runner_pool)

  return app
