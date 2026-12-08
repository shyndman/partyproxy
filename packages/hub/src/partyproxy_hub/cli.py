"""CLI entrypoint for running the PartyProxy Hub."""

import os

import typer
import uvicorn
from libsh.logging import get_logger
from partyproxy_protocol import configure_logging

from partyproxy_hub.app import create_app
from partyproxy_hub.config import (
  DEFAULT_CROSS_DOMAIN_COOLDOWN_MAX_S,
  DEFAULT_CROSS_DOMAIN_COOLDOWN_MIN_S,
  DEFAULT_HUB_HOST,
  DEFAULT_HUB_PORT,
  DEFAULT_SAME_DOMAIN_COOLDOWN_MAX_S,
  DEFAULT_SAME_DOMAIN_COOLDOWN_MIN_S,
  PARTYPROXY_TOKEN_ENV,
  CooldownConfig,
  HubConfig,
)

LOGGER = get_logger(__name__)
app = typer.Typer(add_completion=False, help="Run the PartyProxy Hub server.")


@app.command()
def serve(
  host: str = typer.Option(DEFAULT_HUB_HOST, help="Bind address for the Hub HTTP/WS server."),
  port: int = typer.Option(DEFAULT_HUB_PORT, help="Bind port for the Hub HTTP/WS server."),
  token: str | None = typer.Option(
    None,
    envvar=PARTYPROXY_TOKEN_ENV,
    help="Shared bearer token authenticating connecting Runners.",
  ),
  same_domain_min_s: float = typer.Option(
    DEFAULT_SAME_DOMAIN_COOLDOWN_MIN_S,
    help="Minimum cooldown (seconds) between Fetches to the same domain per Runner.",
  ),
  same_domain_max_s: float = typer.Option(
    DEFAULT_SAME_DOMAIN_COOLDOWN_MAX_S,
    help="Maximum cooldown (seconds) between Fetches to the same domain per Runner.",
  ),
  cross_domain_min_s: float = typer.Option(
    DEFAULT_CROSS_DOMAIN_COOLDOWN_MIN_S,
    help="Minimum cooldown (seconds) between Fetches across domains per Runner.",
  ),
  cross_domain_max_s: float = typer.Option(
    DEFAULT_CROSS_DOMAIN_COOLDOWN_MAX_S,
    help="Maximum cooldown (seconds) between Fetches across domains per Runner.",
  ),
  log_level: str | None = typer.Option(None, help="Log level override (defaults to LOG_LEVEL)."),
) -> None:
  """Start the PartyProxy Hub HTTP and WebSocket server."""
  configure_logging(level=log_level)

  resolved_token = token or os.getenv(PARTYPROXY_TOKEN_ENV)
  if not resolved_token:
    LOGGER.error("Missing required Hub authentication token.", env_var=PARTYPROXY_TOKEN_ENV)
    raise typer.Exit(code=1)

  config = HubConfig(
    host=host,
    port=port,
    token=resolved_token,
    cooldown=CooldownConfig(
      same_domain_min_s=same_domain_min_s,
      same_domain_max_s=same_domain_max_s,
      cross_domain_min_s=cross_domain_min_s,
      cross_domain_max_s=cross_domain_max_s,
    ),
  )

  LOGGER.info(
    "Starting PartyProxy Hub.",
    host=config.host,
    port=config.port,
    same_domain_cooldown_s=(same_domain_min_s, same_domain_max_s),
    cross_domain_cooldown_s=(cross_domain_min_s, cross_domain_max_s),
  )
  uvicorn.run(create_app(config), host=config.host, port=config.port, log_config=None)
