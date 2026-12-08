"""Configuration models for the PartyProxy Hub."""

from pydantic import BaseModel, Field

DEFAULT_HUB_HOST = "0.0.0.0"
DEFAULT_HUB_PORT = 8191
DEFAULT_SAME_DOMAIN_COOLDOWN_MIN_S = 6.0
DEFAULT_SAME_DOMAIN_COOLDOWN_MAX_S = 12.0
DEFAULT_CROSS_DOMAIN_COOLDOWN_MIN_S = 2.0
DEFAULT_CROSS_DOMAIN_COOLDOWN_MAX_S = 4.0
PARTYPROXY_TOKEN_ENV = "PARTYPROXY_TOKEN"


class CooldownConfig(BaseModel):
  """Per-Runner randomized cooldown windows between consecutive Fetches."""

  same_domain_min_s: float = Field(default=DEFAULT_SAME_DOMAIN_COOLDOWN_MIN_S, ge=0.0)
  same_domain_max_s: float = Field(default=DEFAULT_SAME_DOMAIN_COOLDOWN_MAX_S, ge=0.0)
  cross_domain_min_s: float = Field(default=DEFAULT_CROSS_DOMAIN_COOLDOWN_MIN_S, ge=0.0)
  cross_domain_max_s: float = Field(default=DEFAULT_CROSS_DOMAIN_COOLDOWN_MAX_S, ge=0.0)


class HubConfig(BaseModel):
  """Runtime configuration for the PartyProxy Hub server."""

  host: str = DEFAULT_HUB_HOST
  port: int = Field(default=DEFAULT_HUB_PORT, ge=1, le=65_535)
  token: str = Field(min_length=1)
  cooldown: CooldownConfig = Field(default_factory=CooldownConfig)
