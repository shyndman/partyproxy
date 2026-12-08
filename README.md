# PartyProxy

A human-in-the-loop web fetch relay that serializes requests from homelab services through a persistent, headed Camoufox session on an Operator's workstation.

See [GLOSSARY.md](./GLOSSARY.md) for the domain vocabulary (**Hub**, **Runner**, **Fetch**, **Challenge**, **Operator**) and [ADR-0001](./docs/adr/0001-hub-runner-camou-architecture.md) for the architectural rationale.

## Workspace layout

```text
packages/
├── protocol/   # Shared Pydantic HTTP/WebSocket models and libsh logging setup
├── hub/        # FastAPI Hub (POST /v1, GET /health, WS /ws/runner)
└── runner/     # Workstation Runner driving camou over an outbound WebSocket
```

## Quick start

Install dependencies and `prek` hooks:

```sh
uv sync
prek install
```

Start the Hub (speaks Byparr/FlareSolverr `POST /v1`):

```sh
PARTYPROXY_TOKEN=dev-secret uv run partyproxy-hub --port 8191
```

Start a workstation Runner:

```sh
PARTYPROXY_TOKEN=dev-secret uv run partyproxy-runner \
  --hub-url ws://127.0.0.1:8191/ws/runner \
  --runner-id "$(hostname)"
```

Issue a Fetch:

```sh
curl -X POST http://127.0.0.1:8191/v1 \
  -H 'Content-Type: application/json' \
  -d '{"cmd": "request.get", "url": "https://example.com/", "maxTimeout": 120000}'
```

When a Fetch hits a Challenge, the Runner sends a critical desktop notification (`notify-send`) and waits until the Operator clears it in the headed Camoufox window (or `maxTimeout` expires).
