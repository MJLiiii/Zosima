# Decisions

## Chosen by you

| Topic | Decision | What follows from it |
| --- | --- | --- |
| Scope | General agent, nothing special per task | Few general tools. New abilities are text files (skills), not new code. |
| Engine | New agent loop, written for Zosima | We own retries, context limits, saving state and recovery. |
| Language | Rust, as much as possible | One binary. Nix files and small shell commands are the exceptions. |
| Access | Runs as `mjli` with full access | It can reach root, your SSH keys and all your data. |
| Interface | Service on `ms02` plus Telegram | Tasks continue when you disconnect. No open port is needed. |
| System changes | Switch automatically | Needs a health check and automatic rollback. |
| Git | Commit and push `main` after a healthy switch | `main` matches the running system. The macbook also gets shared changes. |
| Its own code | May change, redeploy and push itself. Asks first for the guard and its safety rules | Uses the same build, check and rollback path. A mistake in the guard would show only at the next change. |
| Who decides | The model, as much as possible | Few fixed rules in code. See the main rules in [detailed-design.md](detailed-design.md). |
| Structure | As simple as possible | A part is added only when something does not work without it. |
| Sandbox | The model decides when to use it | Normal commands have full access. Unknown code and web pages can go to a helper that sees only one folder. |
| Own initiative | May look whenever it thinks it is useful, but without a request it only looks and tells | It can find problems early and does not surprise you. It uses some of the plan's limit. |
| Ask first | Only for actions that cannot be undone. Only the model decides which ones | Simple and general, but nothing in code stops a wrong decision. The advice list is in [architecture.md](architecture.md). |
| Cost | Report use only, no limit of our own | For now Zosima uses the DeepSeek API, which is paid per use. When a plan reaches its limit, the next model in the order goes on, or the task waits for the reset. |
| Backup | On `ms02` only, no cloud | Undoes mistakes, but not a failed disk. See [backup.md](backup.md). |
| Alyosha | Start clean, copy no code | See below. |

## Zosima and Alyosha

You already have a general agent in Rust: Alyosha 1.0.0, about 28,000 lines including tests.
It has an agent loop, a Telegram bridge, saved sessions, memory, skills and schedules. The
real difference is trust:

| | Alyosha | Zosima |
| --- | --- | --- |
| Runs in | A container, away from the host | The host, as `mjli` |
| Can change NixOS | No | Yes |
| Commands run as | A separate user that cannot read the keys | You |
| Extra services | PostgreSQL and GPROXY | PostgreSQL (already on the server) and CLIProxyAPI |

**Decision: start clean.** No code is copied from Alyosha. Zosima stays small and is designed
for full access from the start. The cost is that we write and test the Telegram, model and
shell parts again.

## Proposed by me

Tell me if you disagree with any of these.

### Model access: plain HTTP to CLIProxyAPI

CLIProxyAPI already translates between providers. So Zosima needs only one format, the OpenAI
Responses format, and sends it with a few direct HTTP calls. Our main model uses this format
itself, so nothing is translated for it.

The earlier choice, the `genai` library, is dropped. It also translates between providers, so we
would have the same job done twice. It is not at version 1.0, and it reports a broken reply as
complete for OpenAI.

Cost: for models from other providers we depend on the translation in CLIProxyAPI. We have not
tested how well it keeps their reasoning between tool calls.

### Gateways compared (2026-12-22)

A gateway is a separate small server between Zosima and the providers. Memory was measured on
`ms02`, just after starting, with no accounts and no requests.

| Gateway | Language | Size with everything it needs | Memory when idle | ChatGPT sign-in | License |
| --- | --- | --- | --- | --- | --- |
| **GPROXY** 4.2.5 | Rust | 16 MB | 50 MB | Yes | AGPL-3.0 |
| CLIProxyAPI 8.1.31 | Go | 122 MB | 91 MB | Yes | MIT |
| Bifrost 2.3.2 | Go | 199 MB | 342 MB | Not mentioned | Apache-2.0 |

**Decision: CLIProxyAPI, from nixpkgs.** GPROXY uses less memory, but the difference does not
matter here, and CLIProxyAPI fits NixOS better:

- nixpkgs has the package **and** a service module, `services.cliproxyapi`. Updates come with the
  normal system updates, so we do not package it ourselves.
- The module runs it as a separate, locked-down user, which also keeps the sign-in.
- It is much more widely used.

Settings to use: listen on `127.0.0.1` only, require a key, and set `disable-control-panel`. A test
showed that this stops the download of its management page. It still asks the internet for the
newest version numbers of a few other tools, which we do not use.

Three more settings matter:

- By default it makes requests look as if they come from OpenAI's own Codex program. We turn this
  off (`disable-codex-cloaking`), so requests say honestly that they come from `zosima`. OpenAI may
  refuse them. Then you decide what to do.
- By default it adds an image generation tool to every request. We turn this off.
- It does not repeat failed requests. Zosima does that, so it happens in one place.

**DeepSeek** (checked 2026-12-22): the first provider we test with, because an API key is made for
use in any program. It is paid per use. It has its own Responses API, so CLIProxyAPI does not need
to translate. `is-compat` must be on, or DeepSeek's reasoning is lost and it refuses the next
request. `deepseek-flash` can see images, `deepseek-v4-pro` cannot.

**Gemini** (checked 2026-12-22): use an API key from Google AI Studio. Google does not allow its
plan sign-ins in programs like ours: Google AI Pro is not supported in other apps at all, and Ultra
only in seven listed apps. A sign-in through a proxy can cost you the access. The API key is paid
per use. Google AI Pro includes $10 of API credit a month, which you must claim in AI Studio.

- Not tested: AISIX and GoModel (young, and made for teams), Helicone's gateway (no code change
  since November 2025).
- **Rules:** OpenAI's page allows plan sign-in for listed partners and for local or open-source
  apps that use its "Codex app-server" sign-in. It does not mention gateways like this one, so this
  use is unclear. Anthropic does not allow other programs to use a Claude plan, so Claude needs an
  API key.

### Other choices

| Topic | Choice | Why |
| --- | --- | --- |
| Chat platforms | Plugins in `src/platforms/`, compiled in, all equal | A new platform changes nothing else. See [platforms.md](platforms.md). |
| Discord | Its Gateway with `tokio-tungstenite`, and direct HTTP calls | Messages arrive at once. A bot framework would bring much that we do not need. |
| Telegram | A few direct HTTP calls | We need about six methods, so a bot framework is not worth it. |
| Task storage | PostgreSQL | It already runs on the server and is in the nightly backup, and the model can search old messages with SQL. The cost: Zosima depends on it, so a broken PostgreSQL must count as an unhealthy system. |
| Memory and skills | Markdown files in Git, only on `ms02` | You can read, edit and undo them. Nothing personal goes to GitHub. |
| Secrets | Files outside Git and the Nix store | Anything in the Nix store can be read by every user on the machine. |

## Sources

- [Bifrost](https://github.com/maximhq/bifrost)
- [CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI),
  [GPROXY](https://github.com/LeenHawk/gproxy)
- [OpenAI: Codex app-server sign-in](https://learn.chatgpt.com/docs/app-server),
  [Anthropic: use of Claude plans](https://code.claude.com/docs/en/legal-and-compliance)
- [genai](https://github.com/jeremychone/rust-genai)
