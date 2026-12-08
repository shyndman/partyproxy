# Hub and outbound WebSocket Runner over `camou` CLI

Status: accepted

PartyProxy splits request intake (**Hub**) from browser execution (**Runner**) across an outbound WebSocket (see [GLOSSARY.md](../../GLOSSARY.md) for domain terms), and drives a persistent headed Camoufox browser by shelling out to the `camou` CLI rather than building a browser extension or embedding an in-container headless solver.

## Considered Options

- **Browser extension + session handoff to headless Camoufox**: rejected because Cloudflare binds `cf_clearance` to IP, User-Agent, and TLS/JA4 fingerprint, so cookies cleared in a daily browser do not reliably transfer to a separate Camoufox binary or host.
- **In-container headless solver over VPN / residential proxy**: rejected because VPN exit IPs loop on Challenges and rotating residential proxies trigger egress-drift failures or ISP blocks.
- **Direct Python import of `camoufox-cli` internals**: rejected in favor of shelling out to `camou --json` so PartyProxy stays decoupled from `camoufox-cli`'s internal API and reuses its existing `--persistent` session daemon.

## Consequences

- Each Operator's Runner connects outbound to the Hub, working across laptop NAT and IP changes and supporting multiple Runners with per-Runner serialization and cooldown pacing.
- Because the headed Camoufox instance stays alive on a secondary desktop workspace, clearances stay warm in memory without headless/headed transitions or cookie handoffs.
