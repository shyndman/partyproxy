"""Tests for PartyProxy HTTP and WebSocket protocol models."""

from partyproxy_protocol import (
  DEFAULT_FETCH_TIMEOUT_MS,
  FetchDispatchMessage,
  FetchErrorCode,
  FetchErrorMessage,
  FetchHttpRequest,
  FetchHttpResponse,
  FetchResultMessage,
  FetchSolution,
  RunnerRegisterMessage,
  parse_hub_message,
  parse_runner_message,
)


def test_fetch_http_request_accepts_byparr_camel_case_fields() -> None:
  request = FetchHttpRequest.model_validate(
    {
      "cmd": "request.get",
      "url": "https://1337x.to/sort-search/children%20of%20men/time/desc/1/",
      "maxTimeout": 60_000,
    }
  )

  assert str(request.url) == "https://1337x.to/sort-search/children%20of%20men/time/desc/1/"
  assert request.max_timeout_ms == 60_000


def test_fetch_http_request_uses_default_timeout() -> None:
  request = FetchHttpRequest.model_validate({"url": "https://example.com"})

  assert request.max_timeout_ms == DEFAULT_FETCH_TIMEOUT_MS


def test_fetch_http_response_serializes_with_byparr_aliases() -> None:
  response = FetchHttpResponse(
    start_timestamp=1_000,
    end_timestamp=2_500,
    solution=FetchSolution(
      url="https://example.com/",
      status=200,
      response="<html>ok</html>",
      user_agent="Mozilla/5.0",
    ),
  )

  dumped = response.model_dump(by_alias=True)
  assert dumped["status"] == "ok"
  assert dumped["startTimestamp"] == 1_000
  assert dumped["endTimestamp"] == 2_500
  assert dumped["solution"]["userAgent"] == "Mozilla/5.0"


def test_ws_messages_round_trip() -> None:
  register = RunnerRegisterMessage(runner_id="scott-laptop")
  parsed_register = parse_runner_message(register.model_dump_json())
  assert parsed_register == register

  dispatch = FetchDispatchMessage(
    fetch_id="fetch-1",
    url="https://example.com/",
    max_timeout_ms=30_000,
  )
  parsed_dispatch = parse_hub_message(dispatch.model_dump_json())
  assert parsed_dispatch == dispatch

  result = FetchResultMessage(
    fetch_id="fetch-1",
    final_url="https://example.com/",
    status=200,
    html="<html>ok</html>",
  )
  assert parse_runner_message(result.model_dump_json()) == result

  error = FetchErrorMessage(
    fetch_id="fetch-1",
    code=FetchErrorCode.CHALLENGE_TIMEOUT,
    detail="Operator did not clear Challenge before deadline",
  )
  assert parse_runner_message(error.model_dump_json()) == error
