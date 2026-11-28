# Glossary

**Room game**: the authoritative in-memory rules for one room, including roster
and round transitions, intent authorization, assignments, slides, and ordered
event and durable-effect descriptions; it owns neither Room connection delivery
nor durable-effect execution.

**Room connection**: The server-side lifetime of one socket's attempt to join a
retained room, its actor-acknowledged identity, same-identity replays, bounded
direct replies, live broadcasts and termination; it owns neither a tab's Room
session nor authoritative game state.

**Room retention** is the registry policy that keeps or removes a room instance
based on host acknowledgement, socket presence, and Room activity.
**Room activity** is an accepted intent that broadcasts a state change.

**Room session**: a tab's current connection and attempt to create or join one
room with one role and optional player name, including pending acquisition of
host credentials, acknowledged identity, and its per-tab recovery record; it
does not own authoritative game state.

**Player round participation**: one acknowledged player's assignment acquisition,
draft responses and sign-off, submission acknowledgement, and prompt-form
presentation for the room's current round; it does not own the Room session or
authoritative game state.

**Performance deck** is Room game's authoritative ordered slide sequence and
cursor for one finalized round, including the controller rules for its slides.

**Performance stage** presents the Performance deck in a tab,
including slide content and index, reader/controller affordances, display stage
dismissal, sizing, and carousel input; it uses Room session identity and server
events and owns neither authoritative game state nor Player round participation.
