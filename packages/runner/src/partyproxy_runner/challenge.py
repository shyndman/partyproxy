"""Pluggable Challenge detection and Operator desktop notification."""

import asyncio
from typing import Protocol

from libsh.logging import get_logger

LOGGER = get_logger("captcha")
CLOUDFLARE_INTERSTITIAL_TITLE = "just a moment..."
NOTIFY_SEND_BIN = "notify-send"
NOTIFY_APP_NAME = "PartyProxy"
NOTIFY_URGENCY = "critical"


class ChallengeDetector(Protocol):
  """Determines whether the currently loaded page is presenting a Challenge."""

  def is_challenge(self, title: str) -> bool: ...


class CloudflareTitleDetector:
  """Conservative PoC detector matching Cloudflare's exact interstitial title."""

  def is_challenge(self, title: str) -> bool:
    """Return True when the page title matches Cloudflare's interstitial."""
    return title.strip().lower() == CLOUDFLARE_INTERSTITIAL_TITLE


class OperatorNotifier(Protocol):
  """Alerts the Operator that a Challenge requires attention in Camoufox."""

  async def notify_challenge(self, domain: str, url: str) -> None: ...


class DesktopNotifier:
  """Sends a critical GNOME desktop notification via notify-send."""

  def __init__(self, notify_bin: str = NOTIFY_SEND_BIN) -> None:
    self._notify_bin = notify_bin

  async def notify_challenge(self, domain: str, url: str) -> None:
    """Alert the Operator via notify-send without stealing Wayland window focus."""
    summary = f"PartyProxy Challenge: {domain}"
    body = f"Clear the Challenge in Camoufox for {url}"

    LOGGER.info("Notifying Operator of Challenge via desktop notification.", domain=domain)
    process = await asyncio.create_subprocess_exec(
      self._notify_bin,
      "--urgency",
      NOTIFY_URGENCY,
      "--app-name",
      NOTIFY_APP_NAME,
      summary,
      body,
      stdout=asyncio.subprocess.PIPE,
      stderr=asyncio.subprocess.PIPE,
    )
    _, stderr_bytes = await process.communicate()
    if process.returncode != 0:
      stderr = stderr_bytes.decode("utf-8", errors="replace").strip()
      LOGGER.warning(
        "Desktop notification command exited non-zero.",
        returncode=process.returncode,
        stderr=stderr,
      )
