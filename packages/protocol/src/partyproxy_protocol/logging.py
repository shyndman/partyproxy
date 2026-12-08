"""Structured logging setup backed by libsh."""

import os
import sys

from libsh.logging import setup_logging

DEFAULT_LOG_LEVEL = "INFO"


def configure_logging(level: str | None = None) -> None:
  """Configure libsh logging: human-readable on interactive TTYs, JSON otherwise."""
  resolved_level = (level or os.getenv("LOG_LEVEL", DEFAULT_LOG_LEVEL)).upper()
  json_output = not sys.stderr.isatty()

  setup_logging(level=resolved_level, json_output=json_output)
