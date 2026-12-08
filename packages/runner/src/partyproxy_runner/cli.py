"""CLI entrypoint for running the PartyProxy workstation Runner."""

import asyncio
import os
import socket

import typer
from libsh.logging import get_logger
from partyproxy_protocol import configure_logging

from partyproxy_runner.camou import CamouCliBrowser
from partyproxy_runner.challenge import CloudflareTitleDetector, DesktopNotifier
from partyproxy_runner.client import RunnerClient
from partyproxy_runner.config import (
  DEFAULT_CAMOU_BIN,
  DEFAULT_CAMOU_SESSION,
  DEFAULT_CHALLENGE_POLL_INTERVAL_S,
  DEFAULT_HUB_WS_URL,
  DEFAULT_KEEPALIVE_INTERVAL_S,
  PARTYPROXY_TOKEN_ENV,
  RunnerConfig,
)
from partyproxy_runner.executor import FetchExecutor

LOGGER = get_logger(__name__)
app = typer.Typer(add_completion=False, help="Run the PartyProxy workstation Runner.")


@app.command()
def connect(
  hub_url: str = typer.Option(DEFAULT_HUB_WS_URL, help="WebSocket URL of the PartyProxy Hub."),
  runner_id: str = typer.Option(
    socket.gethostname(),
    help="Stable identifier for this Runner (defaults to machine hostname).",
  ),
  token: str | None = typer.Option(
    None,
    envvar=PARTYPROXY_TOKEN_ENV,
    help="Shared bearer token authenticating with the Hub.",
  ),
  session: str = typer.Option(DEFAULT_CAMOU_SESSION, help="Persistent camou session name."),
  camou_bin: str = typer.Option(DEFAULT_CAMOU_BIN, help="Path or command name for camou."),
  keepalive_interval_s: float = typer.Option(
    DEFAULT_KEEPALIVE_INTERVAL_S,
    help="Seconds between Camoufox keep-alive heartbeats once started.",
  ),
  challenge_poll_interval_s: float = typer.Option(
    DEFAULT_CHALLENGE_POLL_INTERVAL_S,
    help="Seconds between Challenge clearance checks.",
  ),
  log_level: str | None = typer.Option(None, help="Log level override (defaults to LOG_LEVEL)."),
) -> None:
  """Connect this workstation Runner to the Hub and serve Fetches via Camoufox."""
  configure_logging(level=log_level)

  resolved_token = token or os.getenv(PARTYPROXY_TOKEN_ENV)
  if not resolved_token:
    LOGGER.error("Missing required Runner authentication token.", env_var=PARTYPROXY_TOKEN_ENV)
    raise typer.Exit(code=1)

  config = RunnerConfig(
    hub_url=hub_url,
    runner_id=runner_id,
    token=resolved_token,
    session=session,
    camou_bin=camou_bin,
    keepalive_interval_s=keepalive_interval_s,
    challenge_poll_interval_s=challenge_poll_interval_s,
  )
  browser = CamouCliBrowser(camou_bin=config.camou_bin, session=config.session)
  executor = FetchExecutor(
    browser=browser,
    detector=CloudflareTitleDetector(),
    notifier=DesktopNotifier(),
    poll_interval_s=config.challenge_poll_interval_s,
  )
  client = RunnerClient(config=config, browser=browser, executor=executor)

  LOGGER.info(
    "Starting PartyProxy Runner.",
    runner_id=config.runner_id,
    hub_url=config.hub_url,
    session=config.session,
  )
  asyncio.run(client.run_forever())
