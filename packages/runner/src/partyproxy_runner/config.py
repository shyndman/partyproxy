"""Configuration models for the PartyProxy Runner."""

import socket

from pydantic import BaseModel, Field

DEFAULT_HUB_WS_URL = "ws://127.0.0.1:8191/ws/runner"
DEFAULT_CAMOU_BIN = "camou"
DEFAULT_CAMOU_SESSION = "partyproxy"
DEFAULT_KEEPALIVE_INTERVAL_S = 600.0
DEFAULT_CHALLENGE_POLL_INTERVAL_S = 1.0
DEFAULT_RECONNECT_BASE_S = 1.0
DEFAULT_RECONNECT_MAX_S = 30.0
PARTYPROXY_TOKEN_ENV = "PARTYPROXY_TOKEN"


class RunnerConfig(BaseModel):
  """Runtime configuration for one workstation Runner."""

  hub_url: str = DEFAULT_HUB_WS_URL
  runner_id: str = Field(default_factory=socket.gethostname, min_length=1, max_length=64)
  token: str = Field(min_length=1)
  session: str = Field(default=DEFAULT_CAMOU_SESSION, min_length=1)
  camou_bin: str = Field(default=DEFAULT_CAMOU_BIN, min_length=1)
  keepalive_interval_s: float = Field(default=DEFAULT_KEEPALIVE_INTERVAL_S, gt=0.0)
  challenge_poll_interval_s: float = Field(default=DEFAULT_CHALLENGE_POLL_INTERVAL_S, gt=0.0)
  reconnect_base_s: float = Field(default=DEFAULT_RECONNECT_BASE_S, gt=0.0)
  reconnect_max_s: float = Field(default=DEFAULT_RECONNECT_MAX_S, gt=0.0)
