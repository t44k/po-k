# po-k

*po-k* — from the Hungarian **pók** (spider): one web, with legs reaching every
box that runs Claude Code.

Start Claude Code sessions on any of your machines, watch them work, answer
their questions and send them messages, from a web dashboard, over HTTP, or from
an agent through MCP.

```
 Browser ────WebSocket──┐
 Agent ──MCP── po-k mcp ┤ po-k serve ◀──WebSocket── po-k @box-1 ── claude -p, claude -p, …
 Agent runtime ─/agent──┤                     ◀──── po-k @box-2 ── claude -p, …
 webhooks ◀─────────────┘
```

One binary:

| command | where | what |
|---|---|---|
| `po-k serve` | one machine | dashboard, HTTP API, database, webhooks. Runs no Claude itself |
| `po-k` | every box | the client: connects to the server, waits for commands, runs the sessions |
| `po-k mcp` | next to an agent | stdio MCP server that talks to `po-k serve` |
| `po-k status` | anywhere | configuration, and whether the server answers |

Clients connect outwards, so a box needs no open port. To run sessions on the
server's own machine, start a client there too.

## Install

Needs Rust 1.89 or newer and, for the dashboard, the WASM target and
[Trunk](https://trunkrs.dev). With [mise](https://mise.jdx.dev):

```sh
mise run setup     # once: WASM target and Trunk
mise run build     # target/release/po-k, dashboard included
```

Plain `cargo build --release` works as well; the binary then serves whatever
dashboard was built last, or a page that says there is none.

Every box needs `claude` on its `PATH`, logged in.

## Quick start

On the server:

```sh
po-k serve                         # 0.0.0.0:13658; makes up a token on the first start
cat ~/.config/po-k/auth.token
```

On every box, with the same token:

```sh
POK_TOKEN=<token> po-k --server ws://myserver:13658    # stores the token; later runs need only --server
```

Open `http://myserver:13658/` and log in with the token. Pick **New session**,
choose a box and a directory, and type.

To start both at boot: `po-k serve --install-systemd` on the server, and
`po-k --install-systemd` on the boxes, with `client.server_url` set in
`~/.config/po-k/po-k.yaml`. The client's unit keeps the `PATH` of the shell you
install it from, so that it finds `claude`; install again when that changes.

## The dashboard

- **How long.** Sessions that work, or wait for you, show for how long, in the
  list and in the session.
- **Notifications.** Tick "Notify me when a session stops" and your browser tells
  you when one is done, failed, asks something, was interrupted or cut off, or
  has ended, unless you are looking at it. Browsers allow this only on `https`
  and `localhost`, while the page is open. For everything else, such as your
  phone, let the server send them to an [ntfy](https://ntfy.sh) topic:
  `po-k serve --notify-url https://ntfy.sh/<a name nobody can guess>`. Those
  messages contain the name of the session, the box and the reason, but nothing
  that you or Claude wrote.
- **Files.** Attach, paste or drop images and other files into a message, 20 MB
  together. They are saved to `.po-k-inbox/` in the session's directory, which
  git ignores. Claude sees PNG, JPEG, GIF and WebP images directly and reads the
  rest from there. po-k does not delete them.
- **Pictures.** What a tool shows Claude, such as an image it reads or a
  screenshot it takes, appears in the conversation, and so do the images you
  send. Click one to open it in full. The server keeps them with the
  transcript; the HTTP API has them at `GET /sessions/{id}/images/{image_id}`.
- **Background tasks.** "Tasks" in a session lists the commands and agents that
  Claude runs in the background. Open one to follow what a command prints, or
  what an agent does. The start page lists those that are running anywhere.

## HTTP

```sh
TOK=$(cat ~/.config/po-k/auth.token); H="Authorization: Bearer $TOK"
B=http://myserver:13658

curl -s -H "$H" $B/hosts | jq -r '.[].host'
S=$(curl -s -H "$H" -d '{"cwd": "/workspace", "prompt": "Review the auth module."}' $B/hosts/box-1/sessions)
SID=$(jq -r .session_id <<<"$S"); CUR=$(jq -r .cursor <<<"$S")
curl -s -H "$H" "$B/sessions/$SID/wait?since=$CUR&timeout=600"     # blocks until Claude is done
curl -s -H "$H" "$B/sessions/$SID/messages?offset=-1&size=5"       # the answer
```

`GET /help` is the full reference; `GET /docs` is its machine-readable twin with
the JSON Schema of every body. Both are public.

An agent runtime that follows many sessions, and cannot take webhooks, keeps one
WebSocket open instead: **the job socket**, `GET /agent`, with the same token.
It watches sessions by id and gets each one's state at once, and again whenever
it changes: `working`, `needs_input` (with the question), `finished`, `ended`,
or `unknown`, with a cursor that grows with every outcome. A box that goes away
is reported at once, and a server that goes away closes the socket. After an
interruption the client connects again, watches again, and has the truth.
Sessions are then created with `"wake": false`. `GET /help` has the frames.

## MCP

An agent such as Hermes runs `po-k mcp` over stdio:

```yaml
mcp_servers:
  pok:
    command: po-k
    args: [mcp]
    env:
      POK_URL: http://127.0.0.1:13658
      POK_TOKEN_FILE: /home/me/.config/po-k/auth.token
      POK_WEBHOOK_URL: http://127.0.0.1:8644/webhooks/pok
      POK_WEBHOOK_SECRET_FILE: /home/me/.hermes/pok_webhook_secret   # readable by po-k serve
    timeout: 660          # `wait` can block for 600 s
```

Typical flow: `hosts` → `connect(host, meta)` once to set where wake-ups go →
`create(host, cwd, prompt, wake=true)` → do other work → a signed webhook says
`finished` or `needs_input` → `events` → `answer`, `permission` or `prompt` →
`ack`. Without a webhook, `wait` blocks for up to 10 minutes; a client that has
the job socket (see *HTTP*) passes `wake=false` and follows the session there.

## What to know

- **Sessions stop with the client and resume.** When `po-k` on a box stops, its
  `claude` processes stop too. Each session continues with its next prompt,
  with its full conversation. A turn that was cut off is shown as needing input.
- **A lost connection stops nothing.** Events are logged on the box first and
  sent when the server is back.
- **Billing.** `claude -p` prefers `ANTHROPIC_API_KEY` over a subscription login
  whenever it is set. The client warns at startup and the dashboard shows what
  each box uses.
- **Taking over in a terminal.** End the session in the dashboard; it then shows
  the `claude --resume …` command to copy. A running session has none, so that
  two processes do not write one conversation.
- **Permission mode** defaults to `bypassPermissions`. With another mode, Claude's
  requests appear in the dashboard and wait for an answer.

## Security

Whoever has the token can run commands on every connected box.

- Everything but `/health`, `/help`, `/docs` and the login page needs the token.
  The dashboard exchanges it for an HttpOnly, SameSite=Strict cookie that lasts
  30 days; a new token ends all logins.
- There is no TLS built in. Outside a private network put a reverse proxy in
  front and use `wss://`. It has to pass WebSockets, the `Host` header and
  `X-Forwarded-Proto`.
- Transcripts are untrusted text. The dashboard drops raw HTML, keeps only
  `http(s)` and `mailto` links, and runs under a strict content security policy.
- Webhooks are always signed. Secrets are referenced by variable name or file
  path, never stored.

## Configuration

`~/.config/po-k/po-k.yaml`; every key is optional:

```yaml
auth:
  bearer_token_file: ~/.config/po-k/auth.token
server:
  bind: 0.0.0.0:13658
  notify_url: ""    # an ntfy topic that hears about every session that stops
client:
  server_url: ws://myserver:13658
  name: ""          # default: the host name
  claude: claude    # the executable
```

| flag | variable | for | meaning |
|---|---|---|---|
| `--config` | `POK_CONFIG` | all | config file |
| `--token-file`, `--token` | `POK_TOKEN_FILE`, `POK_TOKEN` | all | the fleet token; a given value is written to the file (mode 0600) |
| `--bind`, `--db` | `POK_BIND`, `POK_DB` | `serve` | address; database (`~/.config/po-k/server.db`) |
| `--notify-url` | `POK_NOTIFY_URL` | `serve` | ntfy topic for notifications |
| `--server`, `--name`, `--claude`, `--state-dir` | `POK_SERVER`, `POK_NAME`, `POK_CLAUDE`, `POK_STATE_DIR` | client | see above; session state (`~/.local/state/po-k`) |
| `--url` | `POK_URL` | `mcp` | the server |
| `--webhook-url`, `--webhook-secret-env`, `--webhook-secret-file`, `--meta` | `POK_WEBHOOK_URL`, `POK_WEBHOOK_SECRET_ENV`, `POK_WEBHOOK_SECRET_FILE`, `POK_META` | `mcp` | defaults for `create`, `watch`, `connect` |

Server and clients must be the same version; a different one is refused with a
message that names both.

## Embedding

Another Rust program can run the server inside its own, under a path prefix,
with its own idea of who is who. zirzen (a dev-box server) does: its
boxes run a po-k client each, and its users see the sessions of their own
boxes at `/pok/`.

```rust
let pok = po_k::server::start(po_k::server::Options {
    db: "/var/lib/me/pok.db".into(),   // a file of its own
    auth: Arc::new(MyAuth),            // impl po_k::auth::Auth
    notify_url: None,                  // one ntfy topic hears every session
    client_hint: Some("Boxes connect by themselves.".into()),
    client_recheck: None,              // ask still_valid (and api, for job sockets) every minute
    frame: None,                       // or the dashboard inside your page
}).await?;
let app = my_router.nest_service("/pok", pok.router());
// … and on shutdown: pok.shutdown().await
```

`Auth` answers four questions, from the request head:

- `api`: who calls the HTTP API and opens the job socket, as a `Principal`
  with a `Scope`: `All`, or `Owner(name)` for somebody who sees only the boxes
  of that owner. The others answer 404, and on the job socket their sessions
  are `unknown`; watches, webhooks and notifications answer 403. For an open job
  socket it is asked again every `client_recheck`; an `Err` or another
  `Principal` ends the connection.
- `dashboard`: who opens the dashboard. `login_url` sends a browser that is
  not signed in to your own sign-in page instead of the token form.
- `client`: which name and owner a connecting box gets (`ClientGrant`). A box
  cannot pick another's name, and when a name changes owner, what the old
  owner's box left is deleted.
- `still_valid`: asked every minute while a box is connected; `false` lets it
  go.

Three routes are WebSocket upgrades that stay open for hours: `/client` (boxes),
`/ui/ws` (the dashboard) and `/agent` (the job socket). Whatever the program puts
in front of the router, middleware or a proxy, has to let the upgrade through
(`Upgrade` and `Connection` headers, no body buffering) and must not end long
requests on a timer.

The dashboard can be a page of yours: give `frame` a `po_k::server::ui::Frame`.
At every load of the page it returns a `PageFrame` for that request, or `None`
for po-k's own page. `head` goes at the end of `<head>`, after po-k's
stylesheet, in place of po-k's title and icon. This is where your title, your
icon and a stylesheet that restyles the dashboard go; waiting sessions are
counted in front of your title. `top` goes above the dashboard, which takes the
rest of the window: your header and navigation, for example. Its inline scripts
are allowed, and so are forms that post to your own site, such as a sign-out
button. `<meta name="pok-name" content="…">` in `head` renames the link to the
start page, which otherwise says "po-k".

The tools of `po-k mcp` can be served by the program itself, over its own
transport or beside tools of its own (zirzen serves them over HTTP at its
`/mcp`). `po_k::mcp::AgentTools` calls the API at a base URL with a token;
`tool_list` answers `tools/list` and `call_tool` one `tools/call`:

```rust
use po_k::mcp::{AgentOptions, AgentTools};
let tools = AgentTools::new(reqwest::Client::new(), AgentOptions {
    base: "http://127.0.0.1:8080/pok".into(),  // where the API is mounted
    token: callers_token,                     // what `Auth::api` sees
    default_webhook: None,                    // `{url, secret_env | secret_file}`
    default_meta: serde_json::Value::Null,
});
let list = tools.tool_list();                          // [{name, description, inputSchema}]
let result = tools.call_tool("hosts", json!({})).await?; // {content, isError, structuredContent}
```

A failed HTTP call is a result with `isError: true` and a message for the
model; `Err(ToolError)` is an unknown tool or arguments the call cannot use.
`file_path` arguments are read on the machine that runs the tools.

`TokenAuth` is the standalone behaviour. Clients connect with
`link::run_until_mismatch`, which returns when the server runs another version,
so a program that updates its binary in place can start again as the new one.
The dashboard is built by Trunk; a build of po-k as a dependency finds it
through `POK_WEB_DIST` (else `crates/pok-web/dist`).

## Code

- `crates/pok-proto` — frames, events and the status rules, shared by server,
  client and dashboard
- `crates/po-k` — the binary: `server/`, `client/`, `cmd/`
- `crates/pok-web` — the dashboard ([Leptos](https://leptos.dev), compiled to WASM)
- `crates/pok-tests` — end-to-end tests with a scripted stand-in for `claude`

`mise run test` runs everything; the tests start no real Claude.
`crates/po-k/tests/fixtures/stream/` holds recorded `claude -p` traffic.

## Upgrading from 0.19

Replace the binary on the server and on every box: they have to be the same
build. New is the job socket, `GET /agent`. A program that embeds po-k lets
WebSocket upgrades through to it, as to `/client`; `Auth::api` decides who
opens it.

## Upgrading from 0.18

Replace the binary on the server and on every box. Nothing changes for a
standalone server; a program that embeds po-k can serve `po_k::mcp`'s tools.

## Upgrading from 0.17

Replace the binary on the server and on every box. A program that embeds po-k
adds `frame` to its `Options`. The dashboard mounts into `<div id="pok">`
instead of `<body>`.

## Upgrading from 0.15

Replace the binary on the server and on every box. The database gains an
`owner` column by itself. Nothing changes for a standalone server.

## Upgrading from 0.14

Replace the binary on the server and on every box, and restart both: they have
to be the same version. Sessions resume with their next message. An open
dashboard reloads by itself.

## Upgrading from 0.13

- Replace the binary everywhere, then run `po-k serve` on one machine and `po-k`
  on the boxes. zellij is no longer needed.
- Sessions running in zellij are not carried over. Finish them first, or
  continue them by hand with `claude --resume`. The old `events.db` is left
  alone; the new database is `server.db`.
- API: sessions are created with `POST /hosts/{host}/sessions` (`POST /sessions`
  is gone), the host `local` is gone, and so are `pane` and `keys`: questions and
  permissions are answered through `permission_requests`, or in MCP with `answer`
  and `permission`.
- `POST /hosts` (MCP `connect`) no longer takes addresses; boxes connect by
  themselves under their own name.
- Permission requests wait until they are answered. Set
  `permission_timeout_secs` to get the old automatic denial.
