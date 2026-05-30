# claude-code-hermes-proxy

A warm-singleton, OpenAI-compatible HTTP proxy that puts the **Claude Code CLI**
behind a `/v1/chat/completions` endpoint, so a [Hermes](https://github.com/) Telegram
agent (or anything that speaks the OpenAI chat API) can use Claude Code as a model
**provider**.

> **Built for the Hermes agent / Telegram use case.** It is a single-user, single-
> session backend by design — not a general multi-tenant inference gateway. See
> [Design choices](#design-choices).

```
Telegram  ──►  Hermes agent  ──►  OpenAI-compatible HTTP  ──►  THIS PROXY  ──►  Claude Code CLI  ──►  Anthropic
   user         (orchestration,        POST /v1/chat/...        (FastAPI,        (one warm
                 tools, memory)                                  warm worker)     stream-json process)
```

---

## Table of contents

- [What it is / what it isn't](#what-it-is--what-it-isnt)
- [Why a warm singleton](#why-a-warm-singleton)
- [How it works](#how-it-works)
- [Requirements](#requirements)
- [Quick start](#quick-start-bare-process)
- [Configuration](#configuration)
- [Tool modes & security](#tool-modes--security-read-this)
- [Wiring it into Hermes](#wiring-it-into-hermes)
- [Deployment](#deployment)
  - [s6 (reference)](#option-a-s6-supervision-the-reference-deployment)
  - [systemd](#option-b-systemd)
- [Verifying it works](#verifying-it-works)
- [Common gotchas](#common-gotchas)
- [FAQ](#faq)
- [Endpoints](#endpoints)
- [License](#license)

---

## What it is / what it isn't

**It is:**

- An OpenAI-compatible shim. It speaks `GET /v1/models` and `POST /v1/chat/completions`
  (streaming **and** non-streaming) so any OpenAI client can target it as a base URL.
- A **warm** backend. It keeps *one* long-lived `claude ... --input-format stream-json
  --output-format stream-json` process alive and feeds messages to it over stdin, so you
  don't pay Claude Code cold-start on every Telegram turn.
- The model layer for a Hermes Telegram bot. Hermes owns conversation state, the tool
  loop, memory, and skills; this proxy just turns "a chat request" into "a Claude turn".

**It is not:**

- A multi-tenant API. There is exactly one worker and one in-flight request at a time
  (others queue). Two unrelated chats share the same warm process.
- A security sandbox. In `full` tool mode it can run shell commands on the host. The
  credential denies are *guardrails, not isolation*. (See [security](#tool-modes--security-read-this).)
- An Anthropic API key proxy. Auth comes from however your `claude` CLI is already
  logged in (subscription or API key on the host); this service forwards nothing of its own.

---

## Why a warm singleton

The naive version spawns `claude -p "..."` once per request. Every single Telegram
message then pays the full Claude Code startup tax: CLI boot, settings + auth load, MCP
server discovery, project-context scan — *before* the model even starts thinking. On a
chat bot that's seconds of latency per message.

This service starts Claude Code **once** and keeps it warm:

```sh
claude -p \
  --input-format stream-json \
  --output-format stream-json \
  --verbose \
  --include-partial-messages \
  --model opus
  # (+ tool/permission flags depending on CCPROXY_CLAUDE_TOOLS_MODE)
```

Each incoming chat request is written to that process's stdin as a stream-json user
message; the JSON event stream on stdout is translated back into OpenAI SSE chunks. After
the first warm-up, follow-up turns respond in ~1–2s instead of cold-starting.

---

## How it works

1. **Startup** — `server.py` launches one `ClaudeWorker`, which spawns the Claude Code
   subprocess (`cwd=/opt/data` by default) and starts async reader loops on stdout/stderr.
2. **Request** — `POST /v1/chat/completions` takes the **last** message's content as the
   prompt (Hermes already manages history, and the worker is itself stateful across turns —
   forwarding the whole list would double-count context).
3. **Serialize** — an `asyncio.Lock` ensures one request at a time. The prompt is written
   to the worker's stdin; stream-json events are read off a queue.
4. **Translate** — `content_block_delta` / `text_delta` events become OpenAI
   `chat.completion.chunk` SSE deltas (streaming) or are concatenated (non-streaming). The
   final `result` event carries token usage.
5. **Resilience** — request timeout, worker crash, or a parse error triggers a clean worker
   restart. An HTTP health watchdog in the run script restarts the whole service if the
   port goes unresponsive.

Switching the requested model (opus ↔ sonnet ↔ haiku) restarts the singleton onto the
corresponding Claude Code alias and keeps it warm there.

---

## Requirements

- **Python 3.10+** (uses `X | Y` typing and `asyncio.subprocess`).
- **[Claude Code CLI](https://docs.claude.com/en/docs/claude-code)** installed and on
  `PATH` as `claude`, already authenticated for the user the service runs as
  (`claude` works from that shell without prompting for login).
- Python deps: `pip install -r requirements.txt` (FastAPI, Uvicorn, Pydantic).
- A supervisor for production (s6, systemd, …). Optional for local testing.

> The `claude` CLI's auth lives in that user's home (`$HOME/.claude`). The proxy sets
> `HOME` so the warm process finds it — make sure `HOME` points at the logged-in user.

---

## Quick start (bare process)

```sh
git clone https://github.com/dgroch/claude-code-hermes-proxy.git
cd claude-code-hermes-proxy
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt

# Safe default mode: no Claude Code tools, Hermes stays in control.
export CCPROXY_CLAUDE_TOOLS_MODE=chat
export PROXY_PORT=8766

python -m uvicorn ccproxy_server:app --host 0.0.0.0 --port 8766
```

Smoke-test it:

```sh
curl -s http://127.0.0.1:8766/v1/models | python -m json.tool
curl -s http://127.0.0.1:8766/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"claude-sonnet-4","messages":[{"role":"user","content":"Reply exactly: OK"}]}'
```

`ccproxy_server:app` is a thin re-export of `server:app` — uvicorn needs an importable
module name with underscores, and it keeps the import path stable across deployments.

---

## Configuration

All configuration is via environment variables (see [`.env.example`](.env.example)):

| Variable | Default | Purpose |
|---|---|---|
| `PROXY_PORT` | `8766` | Port uvicorn listens on. |
| `CCPROXY_CLAUDE_MODEL` | `opus` | Claude Code alias the worker boots with. |
| `CCPROXY_ADVERTISED_MODEL` | `claude-opus-4-8` | Model id echoed to clients / `/v1/models`. |
| `CCPROXY_AVAILABLE_MODELS` | `claude-opus-4-8,claude-sonnet-4,claude-haiku-4-5` | List advertised at `/v1/models`. |
| `CCPROXY_REQUEST_TIMEOUT` | `240` | Seconds to wait for a final result before restarting the worker. |
| `CCPROXY_CLAUDE_TOOLS_MODE` | `chat` | `chat` / `full` / `workspace`. **See security below.** |
| `CCPROXY_CLAUDE_FULL_SETTINGS` | `…/claude-full-settings.json` | `--settings` file used in `full`/`workspace` modes. |

Model selection is by substring: a request for any model id containing `haiku`, `sonnet`,
or `opus` maps to that Claude Code alias; anything else falls back to `CCPROXY_CLAUDE_MODEL`.

---

## Tool modes & security (READ THIS)

`CCPROXY_CLAUDE_TOOLS_MODE` decides how much power the Telegram-reachable Claude Code gets.

### `chat` — default, safe

```
--tools "" --strict-mcp-config --mcp-config '{"mcpServers":{}}'
--disable-slash-commands --setting-sources local
```

No Claude Code tools, no MCP, no slash commands. Claude only generates text. **Hermes
remains the sole orchestration/tool layer.** Use this unless you have a specific reason
not to.

### `full` — powerful, trusted machines only

```
--tools default --permission-mode bypassPermissions
--settings <CCPROXY_CLAUDE_FULL_SETTINGS> --append-system-prompt <guardrail prompt>
```

Claude Code gets its **native tools (including `Bash`), configured MCP servers, slash
commands, and project context**, with permission prompts bypassed.

> ### ⚠️ This means anyone who can message your Telegram bot can run code on the host.
>
> `claude-full-settings.json` adds `deny` rules for credential-ish paths (`.env`,
> `auth.json`, tokens, `.claude/**`) and a few catastrophic shell patterns, and the
> appended system prompt tells the model to refuse to read secrets. **These are
> best-effort policy guardrails, not a sandbox.** With `Bash` enabled, deny-by-glob is
> trivially bypassable (different path, encoding, interpreter, etc.). Treat `full` mode as
> "this bot == a shell on this machine".
>
> Only enable `full` when **all** of these hold:
> - the host is dedicated/disposable or otherwise acceptable to expose,
> - the Telegram bot is locked to *your own* user id(s),
> - there is no sensitive data on the box you can't afford the model to touch,
> - you understand the denies can fail open.

### `workspace` — middle ground

`--tools Read,Write,Edit,Bash` with `bypassPermissions`. Files + shell, but no MCP/slash.
Still **not** a sandbox (it has `Bash`). Same trust requirements as `full`.

---

## Wiring it into Hermes

Point your Hermes `claude-code` provider at the proxy's base URL. Conceptually:

```yaml
providers:
  claude-code:
    base_url: http://localhost:8766/v1
    # api_key can be any non-empty string — this proxy ignores it and relies on
    # the host's `claude` CLI auth.
    api_key: "not-used"
    models:
      - claude-opus-4-8
      - claude-sonnet-4
      - claude-haiku-4-5
```

Then select it per Hermes' normal provider/model selection. Because the proxy forwards
only the last message and the warm worker is stateful, let Hermes manage history as usual.

---

## Deployment

### Option A: s6 supervision (the reference deployment)

This is how it runs in the original Hermes setup. Files live in
[`deploy/s6/`](deploy/s6/):

| File | Role |
|---|---|
| `run` | Starts uvicorn on `:8766`, waits for readiness, then polls `/v1/models` every 5s. Three consecutive failures (or the process dying) exits non-zero so s6 restarts it. Sets the `CCPROXY_*` env and runs uvicorn as the `hermes` user. |
| `type` | s6 service type (`longrun`). |
| `log/run` | `s6-log` rotation into a log dir. |
| `register.sh` | Recreates the live `/run/service/...` slot from this persistent source on each boot (tmpfs-friendly), seeding the `supervise/`/`event/` FIFOs with the right ownership. |

The HTTP **watchdog** in `run` is the important bit: a warm singleton can wedge (hung
subprocess, stuck stdin) while the port still listens. Polling a real endpoint and forcing
a restart after N failures is what keeps a long-lived bot healthy.

> The reference scripts hard-code `/opt/data/...` paths, the `hermes` user, and
> `/opt/hermes/.venv/bin/python`. **Edit those for your host** before using them.

### Option B: systemd

A ready-to-edit unit is in [`deploy/systemd/ccproxy-stream.service`](deploy/systemd/ccproxy-stream.service):

```sh
sudo cp deploy/systemd/ccproxy-stream.service /etc/systemd/system/
sudoedit /etc/systemd/system/ccproxy-stream.service   # fix User, paths, env
sudo systemctl daemon-reload
sudo systemctl enable --now ccproxy-stream
journalctl -u ccproxy-stream -f
```

`Restart=always` covers crashes; add your own external health check if you want the
"port is up but wedged" protection the s6 watchdog gives.

---

## Verifying it works

Non-streaming:

```sh
curl -s http://127.0.0.1:8766/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"claude-sonnet-4","messages":[{"role":"user","content":"Reply exactly: OK"}],"stream":false}'
```

Streaming (you should see incremental `data:` chunks then `[DONE]`):

```sh
curl -N -s http://127.0.0.1:8766/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"claude-sonnet-4","messages":[{"role":"user","content":"Reply exactly: STREAM_OK"}],"stream":true}'
```

Health / introspection:

```sh
curl -s http://127.0.0.1:8766/health  | python -m json.tool   # worker_alive, active_model, last_error...
curl -s http://127.0.0.1:8766/        | python -m json.tool   # mode, tools_mode
```

---

## Common gotchas

- **`claude: command not found` in the service, but it works in your shell.** The CLI
  isn't on the service's `PATH`, or the service runs as a different user without it
  installed. Use an absolute path / fix `PATH` in the unit, and confirm the service user
  is the one logged into Claude Code.
- **Auth errors / "please run /login" from the warm worker.** `HOME` doesn't point at the
  user whose `~/.claude` holds valid auth. The s6 `run` sets `HOME=/opt/data`; the systemd
  unit sets `Environment=HOME=...`. Match it to where `claude` is authenticated.
- **First message after a (re)start is slow.** Expected — that request pays warm-up/session
  init. Subsequent turns are fast. Don't set `CCPROXY_REQUEST_TIMEOUT` too low or you'll
  kill the worker mid-warm-up.
- **Port listens but requests hang forever.** The warm subprocess wedged. That's exactly
  what the watchdog is for (s6). Under systemd, add an external `/health` poller, or just
  `systemctl restart`.
- **Two chats bleed together / replies feel out of order.** This is a **single** worker
  shared across everything. It's built for one Hermes user/session. For true isolation you
  need session-affined workers (see FAQ) — don't point a multi-user bot at one instance.
- **Changing the model "restarts" Claude.** Switching opus/sonnet/haiku restarts the
  singleton onto that alias. The next request re-warms. Pick one model for steady latency.
- **It only reads the last message.** By design. If you front it with a raw OpenAI client
  that expects full-history replay, note that history is the *caller's* job here (Hermes
  does this). Putting important context only in earlier messages will lose it.
- **`temperature` / `max_tokens` are accepted but not forwarded.** Claude Code controls its
  own generation; these OpenAI fields are tolerated for client compatibility and ignored.
- **`full` mode "denies" didn't stop something.** Re-read the security section: denies are
  guardrails, not a sandbox. If you needed them to hold, you wanted `chat` mode.
- **Editing `server.py` doesn't take effect.** uvicorn isn't auto-reloading in production.
  Restart the service (`s6-svc -t …` / `systemctl restart …`). For dev, run uvicorn with
  `--reload`.

---

## FAQ

**Can it handle multiple Telegram users / parallel requests?**
Not concurrently — one worker, one in-flight request, the rest queue (ordered). It's
intentional: Hermes owns per-session state and ordered replies matter more than parallelism
for a DM bot. To scale, run **session-affined** workers (one warm process per
session/cron job, routed by a key) rather than a blind round-robin pool, so conversation
state and reply ordering don't get split across workers.

**Does it need an Anthropic API key?**
No key of its own. It relies entirely on the host `claude` CLI's existing login
(subscription or API key). The `api_key` your client sends is ignored.

**Why forward only the last message?**
The warm worker is stateful across turns and Hermes already manages history; replaying the
whole list would duplicate context every turn.

**Does it count tokens?**
It surfaces usage from Claude Code's final `result` event (input + cache + output) in the
non-streaming response's `usage` field.

**Subscription/rate limits?**
All requests share the host's single Claude Code identity, so its usage/limits are shared
across every chat and any future worker pool.

---

## Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/` | Status: mode, `tools_mode`, `worker_alive`. |
| `GET` | `/health` | Worker liveness, active/advertised model, last session id, last error. |
| `GET` | `/v1/models` | OpenAI-style model list from `CCPROXY_AVAILABLE_MODELS`. |
| `POST` | `/v1/chat/completions` | OpenAI chat completions, `stream` true/false. |

---

## License

[MIT](LICENSE). Provided as-is; **you** own the security posture of wherever you deploy it —
especially in `full`/`workspace` modes.
