# PartyProxy

A human-in-the-loop web fetch relay that serializes requests from homelab services through a persistent, headed browser session on the operator's workstation.

## Language

**Hub**:
The server that accepts caller HTTP requests, serializes them, and dispatches them to a connected Runner.
_Avoid_: proxy server, distribution bus, broker

**Runner**:
The workstation-side process that connects to the Hub and drives the persistent browser session.
_Avoid_: worker, endpoint, agent, client

**Fetch**:
A single serialized request to load a URL in the Runner's browser and return its resolved HTML.
_Avoid_: command, job, task

**Challenge**:
An anti-bot gate or interstitial that requires human interaction in the Runner's browser to clear.
_Avoid_: bot blocker, block, captcha

**Operator**:
A human user who runs a Runner and clears Challenges in their browser.
_Avoid_: user, admin, client
