# The Channel 0 News — realtime backend

A re-platform of the original PHP/MySQL party game into a push-based realtime
multiplayer backend in **Rust (Axum + WebSockets)**. The game flow is preserved
exactly; the transport moved from HTTP polling to authoritative server state
broadcast over WebSockets.


## History

This is a **re-platform** of the original PHP/MySQL app (HTTP polling) into a
push-based realtime backend. The historical source is archived at
[channel-zero-news-php](https://github.com/JacobStephens2/channel-zero-news-php).
Live game: [channelzeronews.app](https://channelzeronews.app).

## The game

A host enters participant names and opens submissions. Each player picks their
name, sees who they're writing *for* (a ring: each writes for the next), and
fills out a prompt set's prompts plus a sign-off. Once everyone has submitted,
the host starts the performance: a slide carousel where each player's partner
reads their script while that player drives the teleprompter. Afterwards the
host archives the round so the responses are retained but not reused.

## Architecture

```
channel-zero/
├── migrations/            SQLx migrations (prompt_sets, responses, response_archive)
└── src/
    ├── main.rs            binary: wire DB + router, serve
    ├── app.rs             AppState + router construction + serving with peer addresses
    ├── routes.rs          REST: create/join room, prompt sets
    ├── client_address.rs  the client address a room create counts against
    ├── ws.rs              WebSocket upgrade + frame/JSON conversion
    ├── connection.rs      Room connection admission, identity, delivery + termination
    ├── connection/replies.rs  direct result publication and snapshot markers
    ├── room.rs            per-room actor: command queue, delivery + effect execution
    ├── room_game.rs       opaque, pure Room game: intents → ordered reactions
    ├── direct.rs          per-connection direct reply channel (fixed capacity)
    ├── registry.rs        live rooms by join code and Room retention deadlines
    ├── state.rs           shared game value types + limits
    ├── protocol.rs        serde message enums (client intents ↔ server events)
    ├── db.rs              SQLx persistence
    └── error.rs           typed error → HTTP/WS responses
```

### Concurrency model (the centerpiece)

Each room is a **single Tokio task that owns its opaque `RoomGame`** — there are no
locks around game state, and all mutation is serialized through one `mpsc`
command queue, so torn reads/writes are impossible. Connections send *intents*;
the actor calls `RoomGame::apply(role, name, intent)` and:

* fans **broadcast** events (room state, submission progress, slide changes) out
  to every subscriber via a `tokio::sync::broadcast` channel, and
* sends **direct** events (your assignment, errors, pong) back to just the
  originating connection, over that connection's fixed-capacity direct reply
  channel. The actor never waits on it: a connection whose channel overflows
  is closed instead, so a client that stops reading cannot stall the room or
  stay open after missing a reply.

The server is the single source of truth. Clients render state and send intents;
they never send state.

Room game is synchronous and pure. `RoomGame::new(code, prompt_sets, host_token)`
captures room metadata, the catalog and host credential once; `apply` is its only
intent operation. The active phase owns the ordered roster in Lobby, assignments
and submissions in Collecting, and the finalized entries and Performance deck in
Performing and Archived. Starting the performance captures the entries once for
the deck and both durable writes. Archive retains the entries and deck cursor
until a new round opens an empty Lobby. Room game handles authorization and join
replay from this state. Each `Reaction` carries ordered broadcasts and durable
effects alongside a typed direct result. Ordinary replies carry ordered events,
an accepted join carries the acknowledged role and optional name, room state,
submission progress and any final assignment or slide, and a rejected join
carries the error code and message. Mutable representation, raw transitions and
projection helpers are private to the `room_game` module. The actor supplies
trusted connection role/name and executes effects sequentially after delivery
enqueueing. A later Pong confirms that the actor finished the preceding effects.
Shared `PromptSet`, `Phase`, `Slide`, `ArchivedEntry` and limits live in `state`.

`connection::run(registry, incoming, outgoing)` owns one Room connection. Both
the WebSocket adapter and controlled in-process adapters supply a standard
futures stream of parsed intents, malformed text or non-text frames, plus a
sink of server events. Stream errors/end and sink errors end the attempt. The
runner acquires the registry's socket guard, combines the retained room code
with the actor-acknowledged role and name, and dispatches later intents with
that frozen identity. Matching joins replay the snapshot, and host replays
must still present the token. A rejected initial join sends the error and ends
the attempt. A rejected replay leaves the connection's identity and
subscription in place.

In one actor turn, the actor publishes Room activity and broadcasts from any
self-registration, then hands the direct result to the private Room connection
reply module. On acceptance, the reply module cuts a fresh broadcast
subscription and queues the complete snapshot. A typed start carries the
subscription and acknowledged identity and projects to `Joined` for both
admission and replay. The typed end carries the final event. Each actual
message occupies one of 32 direct-queue slots. The runner drops the replaced
subscription and any event selected from it, then delivers the direct prefix
through the typed end before delivering post-cut broadcasts. Parser errors can
interleave with that prefix. Direct replies take priority, including a readiness
recheck before writing a selected broadcast. Broadcasts retain the 256-event
lag/skip policy.

Scoped input/output futures run under overflow and actor-closure supervision.
Any terminal event cancels sibling work, including pending writes, and drops
the guard; cancelling the runner does the same. No detached forwarding task
keeps a socket alive. The runner reports initial host acceptance to the
registry before starting the `Joined` write and polls later input once that
write completes. Removal cancels pending writes, attempts a final `unknown_room`
within the one-second write grace, and releases the socket guard. Room session,
Player round participation and Performance stage
remain tab-side owners with their current interfaces.

### Roles & authority

Host, player, and display screen are all WebSocket clients distinguished by
**role**. A connection's role/identity is established once at join (the host
must present the secret token issued by `POST /api/rooms`) and held in
server memory thereafter — the client cannot re-assert or escalate it.
Host-only actions (open submissions, start, advance slides, archive) are
enforced by Room game using the actor's trusted context, not just the UI. Host
join/replay intents still validate the captured host token every time.

### Persistence boundary

> **Live game state lives in memory; the database holds durable artifacts only.**

* **In memory** (room actors): the roster, partner ring, prompt assignments,
  submitted answers, current slide — everything that changes during a game.
* **In Postgres**: the prompt-set catalog, each room's *finalized* responses
  (written when the game starts), and the append-only archive of past rounds
  (written on archive, which also clears the database's current responses —
  mirroring the original insert-select-then-delete). Archive retains the
  in-memory roster/responses and slide index; NewRound clears them for an empty
  lobby.

A dropped connection cannot corrupt a room: state only changes on explicit
intents, so a player can disconnect mid-submission and reconnect to resubmit.
Database writes are best-effort side effects — a DB failure is logged and never
breaks the in-memory game.

### Room retention

Rooms live only in memory. The registry (`src/registry.rs`) runs one cancellable
watcher per retained room instance and owns all three removal deadlines:

* **Host join:** a room whose host join is not acknowledged within 500 ms of
  creation (`IDLE_WITHOUT_SOCKET`) is removed, even with display or player
  sockets attached.
* **No socket:** once its host join is acknowledged, any socket clears the
  socket deadline. Each last socket close starts a fresh 500 ms empty interval.
* **Activity:** a room with no Room activity for 2 hours
  (`IDLE_WITHOUT_ACTIVITY`), counted from creation or its last activity, is
  removed even with sockets attached. Room activity is an intent the room
  accepts and broadcasts as a state change; pings, joins that add no player
  and rejected intents don't count. The actor publishes the activity timestamp
  before queuing the broadcasts.

Before removing a room on expiry, the registry rechecks the current instance,
socket state, and activity. Both explicit removal and expiry stop the actor
and cancel pending durable effects. Attached connections attempt a final
`unknown_room` within the one-second write grace and then close. A client that
receives it clears its recovery record. Creation retains at most 128 live rooms
(`MAX_LIVE_ROOMS`) and answers 503 past that. A further join to a room that
already has 128 concurrently open sockets (`MAX_SOCKETS_PER_ROOM`) receives
`room_full` and closes, and can join again once one of the room's sockets
closes, unless the join presents that room's host token. That join is admitted
even when the room is full, so display sockets cannot lock the host out. A
display or player join without the token, and a host join with a missing or
invalid token, still receives `room_full`.

## REST surface

| Method | Path                 | Purpose                                                                                               |
|--------|----------------------|-------------------------------------------------------------------------------------------------------|
| GET    | `/health`            | liveness                                                                                              |
| POST   | `/api/rooms`         | create a room → `{ code, host_token }`; 429 `too_many_rooms` when the client address has 8 live rooms |
| GET    | `/api/rooms/:code`   | join validation → `{ exists }`                                                                        |
| GET    | `/api/prompt-sets`   | the prompt-set catalog                                                                                |
| GET    | `/ws`                | the realtime game socket                                                                              |
| `/`    | (static)             | the test client                                                                                       |

The client address is the rightmost `X-Forwarded-For` entry when the request
comes from loopback (the local Apache appends it) and the TCP peer otherwise,
with IPv6 counted by its /64. The address can create again once one of its
rooms is removed. The 128-room cap across all addresses still answers 503
`unavailable`.

## Protocol

All WebSocket messages are serde-tagged JSON. Client→server intents
(`join_room`, `add_player`, `start_collecting`, `submit_responses`,
`start_game`, `advance_slide`/`prev_slide`/`goto_slide`, `archive_round`,
`new_round`, `ping`) and server→client events (`joined`, `assignment`,
`room_state`, `submission_progress`, `game_started`, `slide_changed`, `error`,
`pong`) are exhaustively matched — there is no catch-all that silently drops a
message.

## Development

```bash
cp .env.example .env          # set DATABASE_URL
cargo test                    # unit + in-memory WS e2e
set -a; . ./.env; set +a
cargo test --locked --test persistence # DB-backed test (skipped if no DATABASE_URL)
cargo run                     # serves on 0.0.0.0:3471
```

Client interface and entry-wiring tests use Node 22 or newer, with no package
manager or client build step:

```bash
node --experimental-vm-modules --test tests/*.test.mjs
cargo test --locked
```

The VM modules flag lets the wiring harness execute the actual inline client
module and its three allowed imports against controlled browser adapters. Session
tests drive the public `create`, `connect`, `restore`, `send`, and read-only `current`
interface in `static/room-session.mjs`. The existing static router serves all three
native modules directly; `tests/full_flow.rs` checks their production imports,
URLs, source bodies, and JavaScript content types. The database test skips its
DB assertions when `DATABASE_URL` is unset.

Room session acquires host credentials through its asynchronous `requestRoom()`
adapter. `create()` returns a promise of `true` when still-current, validated
credentials construct a socket, or `false` for superseded acquisition or an
operational failure; it does not wait for `joined`. The HTTP adapter only posts
to `/api/rooms`, rejects unsuccessful responses, and returns the decoded payload.
Room session validates and captures that payload, owns ordering across creation,
valid manual joins and valid restoration, and reports current acquisition errors
as `create failed`. Superseded completions are silent, including failures and
late JSON bodies. Invalid joins or missing/invalid recovery do not supersede
pending creation.

Pending or failed acquisition preserves the active connection, event delivery,
sends, Player round participation drafts, Performance stage and acknowledged
recovery record. Only a current successful acquisition enters `connecting` and
resets presentation through the existing session view. The entry delegates its
create click and renders the accepted host code as text from that view, including
restored hosts; later form edits remain pending input. Host credentials are sent
when the captured socket opens and saved in the unchanged `cz_session` record
only after its join acknowledgement. No acquisition lifecycle state, retry,
client build step or authoritative game state is added.

`tests/room_connection.rs` drives the production runner with the real registry
and actor. `tests/common/connection.rs` supplies a framed input stream and a
gated server-event sink, so tests can queue room mutations while a specific
write is pending and verify snapshots, replay, overflow isolation and guard
release through the interface. `tests/persistence.rs` uses admitted host/player
connections too; its Ping/Pong barrier still waits for earlier actor commands
and their ordered durable effects. The actor's library tests use the same
controlled adapters and a gated writer to verify round delivery, the Pong
barrier, and removal while a durable write is pending. `tests/room_game.rs`
replaces the former state-transition and reducer suites: deterministic traces
construct fixtures through `RoomGame` commands and observe returned reactions or later join
replays, using the same interface as the real actor. These tests cover roster
limits, authorization and validation precedence, assignments, all round phases,
ordered/routed events, full slide content/navigation and owned effect snapshots.
Run them with `cargo test --locked --test room_game`. The focused direct-channel
overflow test remains independent. `tests/full_flow.rs`
retains real WebSocket framing, all-role, replay and overflow regressions.
Blocked initial acknowledgements and later writes are checked through gated
Room connections without resuming their output, for both explicit removal and
the host-join creation deadline.

`static/player-round-participation.mjs` owns Player round participation. The entry
constructs it once with the document and a sender that delegates to Room session,
then forwards session views to `updateSession(view)` and accepted server events
to `handle(message)`. The module owns assignment replay, form rendering and draft
DOM, response/sign-off submission, server-confirmed acknowledgement, and prompt
collapse. Entering a new lobby or starting a replacement connection clears those
together. Identical assignments within a round preserve drafts and manual
reopening; a successful replay is limited to one per round, and empty prompt sets
still support sign-off submission. `tests/player-round-participation.test.mjs`
exercises that interface with a controlled document and recording sender; entry
tests verify its wiring through the real Room session. Roster/progress display,
errors, and host round-management controls stay in the entry. Room session retains
identity and connection ownership, and the room actor retains authoritative game state.

`static/performance-stage.mjs` owns Performance stage. The entry constructs one
instance with document/window adapters and a sender delegated to Room session,
then forwards session views to `updateSession(view)` and accepted events to
`handle(message)`. Those are its only public operations. The module coordinates
slide content/index, server-assigned controller eligibility, role presentation,
display dismissal, stage classes, bounded font fitting, resize and local stage
controls, and all carousel buttons/arrow keys. It uses acknowledged identity,
independent of pending join-form edits. A connecting session resets presentation
together; terminal sessions retain the last slide and local viewport controls,
while carousel input requires a joined acknowledged host or player controller.
Slides are processed in delivery order, including before a performing snapshot;
leaving performing clears controller eligibility and re-arms display entry for
the next performance. There is no client deck cache or authoritative game state.
Player round participation remains independent. Deterministic interface tests in
`tests/performance-stage.test.mjs` cover all slide kinds/roles, event ordering,
session and round transitions, carousel intents and font-dependent fit/resize.
Entry tests retain real Room session regressions for host navigation, player
controller handoff, display restore/dismissal/resize and obsolete socket events.

### Database setup (Postgres)

```bash
createdb channelzero
# migrations run automatically on startup; or apply ./migrations manually
```

The original MySQL `tblPrompts` was migrated into `prompt_sets` (the seven
`prompt1..7` columns normalized into a `TEXT[]`), preserving `archived_at`.

## Credits

Original game design & writing: Eric. Web development: Jacob. Realtime
re-platform: Rust/Axum.
