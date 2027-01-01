# po-k HTTP API

`po-k serve` is the server: this API, the dashboard, and the place every box
connects to. It runs no Claude itself. On each box the client (`po-k`) connects
to the server and runs Claude Code sessions as `claude -p` child processes.
`GET /docs` is the machine-readable twin of this page (routes, JSON Schemas,
defaults).

## Conventions

- **Base URL** — `http://<server>:13658` (config `server.bind`).
- **Auth** — every route except `GET /health`, `GET /help`, `GET /docs` needs
  `Authorization: Bearer <token>`, the job socket `GET /agent` included. One
  token for the whole fleet (`~/.config/po-k/auth.token`).
- **Inside another program** — a program that embeds po-k (under a prefix such
  as `/pok`) decides who you are, and may show you only your own boxes. The
  others then answer `404` as if they did not exist, sessions included, and
  `POST /hosts`, `/watches`, `/notifications` and `wake`/`webhook`/`meta` on
  create answer `403`: the job socket (`GET /agent`), `/wait` and the event
  streams take their place.
- **Bodies** — JSON; `Content-Type` is not required. Bad fields give
  `400 {"error": "..."}` naming the field.
- **Boxes** — a box is known by the name its client reports: its host name in
  lower case, or `po-k --name`. `GET /hosts` lists them.
- **Offline boxes** — reading always works, from the server's database.
  Anything that needs the box answers `502` while it is not connected.
- **Version handshake** — clients and `po-k mcp` send `x-pok-version`. A
  different build is refused with `409 {"error": "version mismatch: ...",
  "server_version", "client_version"}`.
- **Cursors** — every event has a per-session `seq`, numbered 1, 2, 3, … Read
  *Cursors* below: mixing them up is the classic reason "the orchestrator never
  noticed the turn finished".

---

## Public

### `GET /health`
`{"ok": true, "version": "0.15.0", "sessions": 2, "hosts": 3, "watches": 1}`

### `GET /help`
This document (`text/plain`). With `Accept: application/json`:
`{"format": "markdown", "version": "...", "content": "<markdown>"}`.

### `GET /docs`
JSON: every route with its parameters, the JSON Schema of every request body
(`schemas.create_session` is what you want first), defaults, status and event
vocabularies, cursor rules, the webhook contract and a quickstart.

---

## Boxes

### `GET /hosts`
`[{host, connected, last_seen_at, version, claude_version, claude_error, auth, models, profiles, webhook, meta, active_watches}]`.
`auth` says what Claude is billed to (`subscription`, or an API key).
`claude_error` is set when `claude` cannot be started there.

### `POST /hosts`
```json
{"host": "jamail-c1",
 "webhook": {"url": "http://127.0.0.1:8644/webhooks/pok", "secret_env": "POK_WEBHOOK_SECRET"},
 "meta": {"platform": "zulip", "chat_id": "stream:eng", "thread_id": "deploy"}}
```
Boxes connect by themselves. This checks that one is there (`404` unknown,
`502` offline) and stores the default webhook and routing meta for watches on
it. `meta` (an object of at most 2 KB) is echoed in every webhook.

### `GET /hosts/{host}`
One box with its live `sessions`.

### `DELETE /hosts/{host}`
Stop its watches and forget its defaults. An offline box disappears entirely,
with its sessions; a connected one stays listed.

### `GET /hosts/{host}/profiles`
Named create presets of that box, see *Profiles*.

### `GET /hosts/{host}/dirs`
`?path=/work` → `{path, parent, dirs, truncated}`: sub-directories, to pick a
`cwd`. Without `path`: the home directory.

---

## Sessions

### `POST /hosts/{host}/sessions`
Start Claude Code in a directory on that box. Nothing is preconfigured: the
request carries everything, and only `cwd` is required.

```json
{
  "cwd": "/workspace",                          // absolute; created if missing
  "name": "api",                                // default: slug of basename(cwd)
  "model": "fable",                             // default fable
  "effort": "xhigh",                            // default xhigh
  "permission_mode": "bypassPermissions",       // default; see /docs defaults.permission_modes
  "prompt": "Review the auth module.",          // first prompt, sent right away
  "files": [{"filename": "shot.png", "content_base64": "..."}],  // go with it, see POST /messages
  "plugins": ["/opt/plugins/review", "https://host/x.zip"],
  "mcp_servers": {
    "linear": {"command": "node", "args": ["/opt/linear-mcp/index.js"], "env": {"LINEAR_TOKEN": "${LINEAR_TOKEN}"}},
    "docs":   {"type": "http", "url": "https://mcp.example.com/mcp", "headers": {"Authorization": "Bearer ${DOCS_TOKEN}"}}
  },
  "agent": "lead-reviewer",                     // an agent NAME from a loaded plugin, never a path
  "add_dirs": ["/other/repo"],                  // cwd is always included
  "system_prompt": "You are reviewing PR 42.",  // appended to Claude Code's own
  "slash_commands": false,                      // true allows skills and /commands in prompts
  "permission_timeout_secs": 300,               // deny unanswered requests; default: wait for an answer
  "profile": "research",                        // preset for the fields left unset here
  "autopilot": {"max_rounds": 24, "max_hours": 8}
}
```

It also takes `"wake": true`, `"webhook"`, `"meta"` and `"ack_timeout_secs"` to
start a watch in the same call; the response then has `"watch"`. See *Watches*.

**201** returns the session, plus `cursor` to arm `/wait` with when a `prompt`
was given. Errors: `400` a bad field, or Claude Code refused to start (the
message is its stderr); `409 {"error", "session_id"}` a live session on that
box has the name; `502` the box is offline.

The session:
```json
{"host": "jamail-c1", "host_connected": true, "session_id": "<uuid>", "cc_session_id": "<uuid>",
 "name": "api", "cwd": "/workspace", "model": "fable", "effort": "xhigh",
 "permission_mode": "bypassPermissions", "status": "idle", "running": true,
 "since": "2026-12-16T20:09:01Z", "stopped": {"reason": "finished", "text": "All tests pass."}, "tasks": [],
 "last_seq": 12, "boundary_cursor": 12, "cost_usd": 0.42, "started_at": "...", "ended_at": null, ...}
```
`since` is when the current work began while the status is `working`, otherwise
when the status last changed. `stopped` says why the session is not working
(`finished`, `failed`, `interrupted`, `permission`, `question`, `cut_off`,
`ended`) with one line about it; `null` while it is. `tasks` are its background
tasks, see `GET /sessions/{id}/tasks/{task_id}`.

`running` says whether a `claude` process is up. A stopped session is not over:
its next prompt resumes it. `cc_session_id` is Claude Code's own id; to take the
session over in a terminal, run `claude --resume <cc_session_id>` in its `cwd`.

### `GET /sessions`
Live sessions of every box; `?all=1` includes ended ones.
### `GET /hosts/{host}/sessions`
The same for one box.
### `GET /sessions/{id}`
One session.
### `DELETE /sessions/{id}`
Stop Claude and end the session for good. The transcript stays readable.
`?purge=1` on an ended session deletes that too.

### `ANY /hosts/{host}/sessions/{*rest}`
Every `/sessions/{id}/...` route is also available below the box the session
runs on, with the same bodies and answers.

---

## Sending input

### `POST /sessions/{id}/messages`
`{"text": "Reply with PONG"}` → `{"ok": true, "bytes": 15, "cursor": 7}`.
`cursor` is the **boundary cursor** to arm `/wait` with. A stopped session is
resumed first. Sent while Claude works, the prompt is queued and Claude picks it
up at its next step. Sent while a `user_question` is open, the text is the
answer to it. `410` when the session has ended.

`"files": [{"filename": "shot.png", "content_base64": "..."}]` sends files along,
20 MB together (`413` above that); `text` may then be empty. The box saves them
to `<cwd>/.po-k-inbox/` (a taken name gets a number) and tells Claude the paths,
which the answer lists as `files`. PNG, JPEG, GIF and WebP images are also shown
to Claude directly. Events name the files, but never contain them; an image has
an `image_id` there, see `GET /sessions/{id}/images/{image_id}`.

### `POST /sessions/{id}/interrupt`
Stop the current turn. Ends an autopilot run.
### `POST /sessions/{id}/clear`
Start over with an empty context. The session id stays; `cc_session_id` changes.
### `POST /sessions/{id}/model`
`{"model": "opus"}` — from the next turn on.
### `POST /sessions/{id}/permission_mode`
`{"mode": "plan"}`
### `POST /sessions/{id}/files`
`{"filename": "data.txt", "content_base64": "..."}` → written to
`<cwd>/.po-k-inbox/data.txt`, replacing an older one. `filename` must be a bare
name. Claude is not told; to send a file with a prompt use `files` above.

### `POST /sessions/{id}/permission_requests/{req_id}`
Answer what `deciding_event` asks (`req_id` is its `payload.request_id`):

| kind | what it is | body |
|---|---|---|
| `permission_request` | Claude wants to use a tool | `{"behavior": "allow"}` or `{"behavior": "deny", "message": "why"}`; `"remember": true` also applies the request's `suggestions`, so the same thing is not asked again |
| `user_question` | AskUserQuestion | `{"behavior": "allow", "answers": {"<question text>": "<option label or free text>"}}`; an array of labels for multi-select |

`404` when that request is no longer open. A request waits until somebody
answers, unless the session has `permission_timeout_secs`. When the client stops
meanwhile, the request is void (`permission_decision` with `behavior:
"cancelled"`).

---

## Reading

### `GET /sessions/{id}/status`
```json
{"session_id": "...", "status": "idle", "cursor": 12, "boundary_cursor": 12,
 "deciding_event": {"kind": "stop", "seq": 12, "ts": "..."},
 "open_requests": [], "autopilot": null, "host_connected": true, "ended_at": null}
```

| status | meaning |
|---|---|
| `working` | a turn is running or a prompt is queued |
| `awaiting_input` | an open `permission_request` or `user_question`, or a turn was cut off (`turn_interrupted`): somebody has to act |
| `idle` | Claude waits for a prompt |
| `ended` | deleted, or the box no longer has it |

`deciding_event.payload` carries the question or request. When the turn failed,
`deciding_event` has `is_error` and `error` (for example an API error).

### `GET /sessions/{id}/wait`
`?since=<boundary>&timeout=<sec>`: block until a turn boundary **newer than
`since`** (idle, awaiting_input or ended), then return the status shape. On
timeout (default 60 s, max 600 s) it returns `200` with `"timed_out": true` —
loop. `since=0` means any past boundary satisfies at once.

### `GET /sessions/{id}/messages`
`?offset=&size=[&wait=&follow=]`, transcript only (`user_prompt`,
`assistant_message`, `tool_use`, `tool_result`, `turn_end`). `offset` and `size`
are **required**: `offset >= 0` returns rows with `seq > offset`; `offset=-1`
returns the latest `size` rows at once. `wait` (default 30, max 60) long-polls
an empty page. `follow=1` with `offset=-1` waits for NEW rows only. Response
`{"messages": [...], "next_cursor": <tail seq>}`.

### `GET /sessions/{id}/events`
The same for all event kinds: `{"events": [...], "next_cursor"}`.

### `GET /sessions/{id}/tasks/{task_id}`
Look into a background task while it runs, or afterwards. The session lists them
as `tasks`: `{id, kind, agent, description, state, started_at, ended_at,
summary, output_file}`, with `kind` `local_bash` (a command) or `local_agent`,
and `state` `running`, `completed`, `failed` or `stopped`. All running ones are
there, and the latest 50 finished ones.

→ `{"task": {...}, "text": "...", "events": [], "from": 0, "to": 812, "more": false}`.
A command has `text`, what it printed; an agent has `events`, its steps in the
shape of session events. Without `?from=` you get the latest part; pass `to` as
the next `from` to go on, at once if `more` is true. `404` unknown task, or its
output is not known yet; `410` the output has been deleted; `502` box offline.

### `GET /sessions/{id}/images/{image_id}`
A picture of the conversation, as itself (`image/png`, `image/jpeg`,
`image/gif` or `image/webp`). Events carry no image data, only ids: a
`tool_result` whose tool showed Claude a picture (it read a PNG, took a
screenshot) has `{"type": "image", "media_type": "image/png", "image_id":
"<sha256>", "bytes": 48213}` in its `content`, and an image sent with a prompt
has an `image_id` in the event's `files`. The id is the SHA-256 of the bytes, so
the answer never changes and can be cached. Pictures above 20 MB, documents, and
the steps of background agents stay out of the transcript: they are
`{"type": "image", "omitted": true, "media_type": ...}`. `404` unknown id.

### `GET /sessions/{id}/messages/stream`
### `GET /sessions/{id}/events/stream`
Server-Sent Events, `?since=<seq>` to resume. Frame:
`event: <kind>\nid: <seq>\ndata: <json>\n\n`; `: keepalive` every 15 s.

### `GET /sessions/{id}/cost`
`{"session_id", "total_cost_usd", "input_tokens", "output_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"}`.
The cost is Claude Code's own estimate; with a subscription it is not a bill.

### `GET /sessions/{id}/capabilities`
What Claude Code reported when it started: tools, MCP servers and whether they
connected, plugins, agents, skills. `reported_by_claude` is false until the
first prompt.

---

## Cursors

| Cursor | Where | Meaning | Use |
|---|---|---|---|
| **tail** | `cursor` on `/status` `/wait`; `next_cursor` on `/events` | highest seq stored | page forward: `/events?offset=<tail>` |
| **boundary** | `boundary_cursor` on `/status` `/wait` and in webhooks; `cursor` from `POST /messages` | seq of the deciding event | `/wait?since=<boundary>` |

Never arm `/wait` with `next_cursor`: the tail can be higher than the boundary,
and the wait would then block until the *next* turn.

---

## Profiles and autopilot

A **profile** is a named create preset. `{"profile": "research", "cwd": ...}`
fills every field the request leaves unset; explicit fields win, and a
`system_prompt` in the request is appended after the preset's. Looked up on the
box: `~/.config/po-k/profiles/<name>.json`, then
`/zirzen/base/po-k/profiles/<name>.json`, then the built-ins. A file has the
create request's fields plus `description`.

Built-in **`research`**: `fable`, effort `max`, `bypassPermissions`, a
one-variable-at-a-time research method as system prompt (lab notebook at
`research/NOTEBOOK.md`), and autopilot with 24 rounds / 8 hours. Create with the
profile, prompt with question, metric and constraints, and you are woken once,
when the run ends.

**Autopilot** sends the next round's prompt itself after every turn. All fields
are optional; `{}` means the defaults:

| field | default | meaning |
|---|---|---|
| `max_rounds` | 24 | turns in the whole run, counting the first prompt |
| `max_hours` | 8 | wall-clock budget from the first prompt |
| `continue_prompt` | research continuation | sent each round; placeholders `{round}` `{max_rounds}` `{elapsed_hours}` `{max_hours}` `{done_marker}` |
| `done_marker` | `RESEARCH COMPLETE` | Claude ends the run by putting this in its final message |
| `pause_secs` | 5 | wait between two rounds |

Each round's end is an `autopilot_round` event and the session **stays
`working`**. The run ends with `autopilot_done` (`reason`: `done_marker`,
`max_rounds`, `max_hours`, `interrupted`, or `errors` after three failed turns in
a row) followed by one ordinary `stop`, so a watch fires exactly once. Failed
turns are retried after 1 and 2 minutes. A run survives a restart of the client.
`status.autopilot` shows the progress.

---

## Notifications for people

The dashboard can show a browser notification whenever a session stops. With
`server.notify_url` (`--notify-url`, `POK_NOTIFY_URL`) the server also posts to
an [ntfy](https://ntfy.sh) topic, e.g. for a phone: the title says which session
stopped and why, the body on which box. Nothing that Claude or you wrote is in
it. A box that stays away for 30 s while its sessions were working is reported
too. Agents should use watches instead.

---

## Job socket

### `GET /agent`
A WebSocket that an agent runtime opens and keeps open to follow the sessions
it started: no webhook into it, no polling (job socket, version 1). A *job* is
a session; its id is the `session_id`. It carries states, not events: each
watched job's state right after the watch, and again whenever it changes. After
any interruption, connect again and watch again, and you have the truth: nothing
is stored, acknowledged or replayed. Create sessions with `"wake": false` then.

- **Login** — `Authorization: Bearer <token>`, as for the API; without it `401`
  before the upgrade. A login that sees only some boxes is welcome: the others'
  sessions are `unknown`. The login is asked again every minute; once it is no
  longer valid the server sends `refused` and closes. No `x-pok-version` needed.
- **Frames** — text, one JSON object each, at most 1 MB. Unknown fields and
  unknown types are ignored.
- **Heartbeat** — both sides ping every 15 s. After 45 s without any frame from
  the client the server drops the connection, and its watches with it.

Client to server:

```json
{"type": "hello", "proto": 1, "client": "synoo 0.1.0"}
{"type": "watch", "jobs": ["<sid>", "<sid>"]}
{"type": "unwatch", "jobs": ["<sid>"]}
{"type": "cancel", "id": 7, "job": "<sid>"}
```

`hello` comes first: anything else first, or another `proto`, is answered with
`refused`, and the connection closes. `watch` adds to the connection's jobs, at
most 1000 (more: `refused` and close); watching a job again sends its state
again. `cancel` does what `POST /sessions/{id}/interrupt` does: the current turn
stops, the session and its history stay.

Server to client:

```json
{"type": "hello", "proto": 1, "server": "po-k 0.20.0"}
{"type": "job", "job": "<sid>", "state": "needs_input", "cursor": 19, "online": true, "host": "box-1", "name": "api",
 "detail": {"kind": "user_question", "seq": 19, "ts": "...", "payload": {"request_id": "...", "questions": [...]}}}
{"type": "job", "job": "<sid>", "state": "needs_input", "cursor": 19, "online": false, "offline_since": "2027-01-01T12:00:00Z", "host": "box-1", "name": "api", "detail": {...}}
{"type": "result", "id": 7, "ok": false, "error": "host \"box-1\" is not connected (last seen ...)"}
{"type": "refused", "error": "protocol 2 is not supported; this server speaks 1"}
```

| `state` | session status | meaning |
|---|---|---|
| `working` | `working` | a turn runs, or a prompt is queued |
| `needs_input` | `awaiting_input` | a question or permission request is open, or a turn was cut off |
| `finished` | `idle` | done; it takes the next prompt |
| `ended` | `ended` | deleted |
| `unknown` | | no such session, its box no longer has it, or this login may not see it; `cursor` 0, `online` false |

- `cursor` is the boundary cursor (`boundary_cursor` of `/status`): the seq of
  the event that decides the state. It grows with every new `needs_input`,
  `finished` or `ended` and survives restarts: remember the last one you acted
  on. A session nothing has happened in yet is `finished` with `cursor` 0.
- `online` says whether the session's box is connected, and changes at once;
  `offline_since` says since when (after a restart of the server: since then).
  Meanwhile `state` is the last one known. Patience is the client's business.
- `detail`, with `needs_input`, `finished` and `ended`: the deciding event's
  `kind`, `seq` and `ts`, the question or request as `payload`, a failed turn's
  `error`, an autopilot run's `autopilot`. Never what Claude wrote; read that
  with `GET /sessions/{id}/messages`.
- A `job` frame is sent only when something in it changed. When a job changes
  several times quickly, only the latest state goes out.
- `result` answers `cancel` with its `id`: `"ok": true`, or `"ok": false` and
  `error` (the box is offline, the job is unknown or has ended).

---

## Watches

A watch calls a webhook at every turn boundary of a session. An agent runtime
that cannot take webhooks uses the job socket instead.

### `POST /watches`
`{"host": "jamail-c1", "session_id": "<sid>", "webhook"?: {...}, "meta"?: {...}, "ack_timeout_secs"?: 900}` →
`201` watch. Starts from the session's current `boundary_cursor`, so an old turn
never fires. `409 {"error", "watch_id"}` if already watched.

**Routing metadata is required.** The effective meta (the host's with the
request's keys on top) must contain non-empty `platform`, `chat_id` and
`thread_id`, e.g. `{"platform": "zulip", "chat_id": "stream:<stream>",
"thread_id": "<topic>"}`. A wake-up lands in a fresh orchestrator turn that
knows only what the envelope tells it. Pass `{"unrouted": true}` only when it is
meant to go to the home channel.

### `GET /watches`
`?host=&state=` → `[{id, host, session_id, webhook, meta, since_boundary, ack_timeout_secs, state, last_event, last_error, created_at, updated_at}]`.
States: `active`, `done` (session ended or lost), `failed`, `stopped`.
### `GET /watches/{id}`
### `DELETE /watches/{id}`
Stops it and cancels its outstanding notifications.

### `GET /notifications`
`?state=&host=&session_id=&limit=`: the one place to see what happened to every
wake-up. `state` ∈ `unacked` (default: pending or delivered, ack still owed),
`pending`, `delivered`, `acked`, `failed`, `cancelled`, `all`. A `failed` or old
`unacked` row **is** a lost completion: read the session and act.
### `GET /notifications/{id}`
### `POST /notifications/{id}/ack`
→ `{"ok": true, "notification_id", "already_acked"}`. Says "handled"; replays
stop. Idempotent. Call it **after** acting, never before.

### Webhook contract

| event | when | ack |
|---|---|---|
| `finished` | Claude is done (status `idle`), including all queued prompts | yes |
| `needs_input` | status `awaiting_input`; see `deciding_event.payload` | yes |
| `ended` | the session ended; the watch is done | yes |
| `session_lost` | the box no longer has the session; the watch is done | yes |
| `connection_lost` | the box has been gone for 30 s | no |
| `connection_restored` | it is back | no |

```json
{"event_type": "pok_notification", "notification_id": "n-...", "attempt": 1,
 "first_delivered_at": null, "event": "finished", "host": "jamail-c1",
 "session_id": "<sid>", "watch_id": "w-...", "status": "idle", "boundary_cursor": 42,
 "deciding_event": {"kind": "stop", "seq": 42, "ts": "...", "payload": null},
 "message": null, "requires_ack": true, "unacked_previous": [],
 "origin": {"platform": "zulip", "chat_id": "stream:eng", "chat_name": "", "thread_id": "deploy", "user_id": "", "user_name": "", "session_key": "", "hint": ""},
 "ts": "..."}
```
`origin` mirrors the watch's meta with every routing key always present, so a
template like `{origin.chat_id}` never renders literally. Headers:
`x-webhook-signature` = hex HMAC-SHA256 of the exact body under the secret named
by `secret_env` (an env var of the `po-k serve` process) or `secret_file`;
`x-request-id` = `<notification_id>:<attempt>`; `x-pok-event: pok_notification`.
Bodies never contain what Claude wrote; read `.../messages` for that.

- After a `2xx` the row is `delivered`. Without an ack within
  `ack_timeout_secs` it is sent again (interval doubling to 1 h, up to 24
  attempts, then `failed`). A replay has `first_delivered_at` set: check
  `GET /notifications/{id}` first and stop if it is already acked.
- Connection refused, `5xx` and `429` are retried after 30 s to 15 m; any other
  `4xx` makes it `failed` (a route or secret problem).
- `unacked_previous` lists older notifications of the same watch still owed an
  ack.
- Everything outstanding is delivered after a restart of `po-k serve`.

---

## Event kinds

Every event is `{seq, ts, kind, ...payload}`.

| kind | meaning |
|---|---|
| `cc_started` | the session exists, with its settings |
| `cc_init` | Claude Code's own report: model, tools, MCP servers, plugins, `api_key_source` |
| `prompt_queued` | a prompt was handed to Claude Code (`source: autopilot` when po-k sent it; `files` that went with it: `[{name, path, bytes, image, image_id?}]`) |
| `user_prompt` | Claude picked the prompt up |
| `turn_start` | Claude started a turn by itself, because a background task finished (`reason`) |
| `assistant_message`, `thinking` | what Claude wrote |
| `tool_use`, `tool_result` | a tool call and its result; `parent_tool_use_id` is set inside a subagent; pictures in `content` are `image_id`s, see `GET /sessions/{id}/images/{image_id}` |
| `permission_request`, `user_question` | Claude waits for an answer |
| `permission_decision` | `behavior`: `allow`, `deny`, `cancelled` |
| `permission_denied` | Claude Code itself refused a tool |
| `turn_end` | one turn's cost and usage; with queued prompts the next turn follows at once |
| `stop` | **the turn boundary**: Claude waits for input. `last_assistant_message`, `interrupted`, `is_error`, `error` |
| `interrupted` | somebody interrupted the turn |
| `turn_interrupted` | the process went away in the middle of a turn; `undelivered` lists prompts Claude never saw |
| `cc_stopped`, `cc_recovered` | the process exited / was resumed |
| `cleared`, `settings_changed`, `compacted`, `rate_limit`, `task_notification` | as named |
| `autopilot_round`, `autopilot_done` | see *Autopilot* |
| `cc_exited` | the session was deleted |

## Restarts and lost connections

- **Connection lost** — sessions keep working. The client keeps every event in a
  log on its box and sends what the server has not got when it is back. Nothing
  is lost or stored twice.
- **Client stopped** — its `claude` processes stop too. Afterwards each session
  shows `idle` and resumes with its next prompt. A turn that was cut off becomes
  `turn_interrupted` (status `awaiting_input`, so a watch fires); send
  `continue`. Autopilot runs go on by themselves.
- **Server restarted** — clients reconnect, watches and outstanding notifications
  go on. Job sockets connect again and watch again.
