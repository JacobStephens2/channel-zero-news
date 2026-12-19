//! The pure, authoritative Room game: construction plus one intent operation.
//!
//! All transitions, authorization, assignments, replay, slides and ordered
//! reaction construction live here. The caller supplies trusted connection
//! identity and owns delivery and best-effort execution of returned effects.
//! No mutable game representation or raw transition is exposed.

mod performance_deck;

use performance_deck::{CurrentSlide, PerformanceDeck, SlideMove};

use crate::protocol::{ClientMsg, ErrorCode, PlayerStatus, Role, RoomSnapshot, ServerMsg};
use crate::state::{
    ArchivedEntry, Phase, PromptSet, MAX_PLAYER_NAME_CHARS, MAX_ROSTER_PLAYERS,
    MAX_SUBMISSION_CHARS,
};

/// A durable side effect for the actor to run against the database, produced by
/// Room game but executed by the async actor loop (best-effort: a DB
/// failure is logged and never corrupts the in-memory game).
#[derive(Debug, PartialEq, Eq)]
pub enum Effect {
    /// Persist the round's finalized responses (on game start).
    SaveFinalResponses(Vec<ArchivedEntry>),
    /// Archive the round's responses (on archive).
    ArchiveRound(Vec<ArchivedEntry>),
}

/// The originating connection's part of a reaction.
#[derive(Debug, PartialEq, Eq)]
pub enum DirectReply {
    Ordinary(Vec<ServerMsg>),
    JoinAccepted(Box<AcceptedJoin>),
    JoinRejected(IntentRejection),
}

impl Default for DirectReply {
    fn default() -> Self {
        Self::Ordinary(Vec::new())
    }
}

/// An acknowledged identity and its ordered post-acknowledgement events.
#[derive(Debug, PartialEq, Eq)]
pub struct AcceptedJoin {
    pub identity: AcknowledgedIdentity,
    /// Room state followed by submission progress at the time of acceptance.
    pub snapshot: [ServerMsg; 2],
    /// The player's assignment while collecting, or the slide while performing.
    pub final_event: Option<ServerMsg>,
}

/// The role and optional name confirmed by Room game on acceptance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcknowledgedIdentity {
    pub role: Role,
    pub name: Option<String>,
}

/// The error details returned when Room game rejects an intent.
#[derive(Debug, PartialEq, Eq)]
pub struct IntentRejection {
    pub code: ErrorCode,
    pub message: String,
}

impl From<IntentRejection> for ServerMsg {
    fn from(IntentRejection { code, message }: IntentRejection) -> Self {
        Self::Error { code, message }
    }
}

/// The set of messages and effects a single command produces.
#[derive(Default, Debug, PartialEq, Eq)]
pub struct Reaction {
    /// Fanned out to every subscriber of the room.
    pub broadcasts: Vec<ServerMsg>,
    /// Sent only to the originating connection.
    pub direct: DirectReply,
    /// Durable side effects to run against the database.
    pub effects: Vec<Effect>,
}

impl Reaction {
    fn direct_only(msg: ServerMsg) -> Self {
        Self {
            direct: DirectReply::Ordinary(vec![msg]),
            ..Self::default()
        }
    }

    fn join_rejected(rejection: IntentRejection) -> Self {
        Self {
            direct: DirectReply::JoinRejected(rejection),
            ..Self::default()
        }
    }
}

/// Opaque authoritative rules for one room, independent of tasks, sockets and DBs.
/// Inspect observable state by issuing a join/replay intent, just like a connection.
pub struct RoomGame {
    state: GameState,
    host_token: String,
}

impl RoomGame {
    /// Capture the room's immutable code, prompt catalog and host credential.
    pub fn new(
        code: impl Into<String>,
        prompt_sets: Vec<PromptSet>,
        host_token: impl Into<String>,
    ) -> Self {
        Self {
            state: GameState::new(code, prompt_sets),
            host_token: host_token.into(),
        }
    }

    /// Handle one client intent with the actor's trusted role/name context.
    /// Joins use the requested identity and check host credentials on every replay;
    /// later intents use the trusted context. Ordered outputs own their data.
    pub fn apply(&mut self, role: Role, name: Option<&str>, intent: ClientMsg) -> Reaction {
        let state = &mut self.state;
        let host_token = &self.host_token;
        match intent {
            ClientMsg::Ping => Reaction::direct_only(ServerMsg::Pong),

            ClientMsg::JoinRoom {
                role: requested,
                name: join_name,
                token,
                ..
            } => join(state, host_token, requested, join_name, token),

            ClientMsg::AddPlayer { name } => {
                host_action(role, |s: &mut GameState| s.add_player(&name), state)
            }

            ClientMsg::RemovePlayer { name } => {
                host_action(role, |s: &mut GameState| s.remove_player(&name), state)
            }

            ClientMsg::StartCollecting => {
                host_action(role, |s: &mut GameState| s.start_collecting(), state)
            }

            ClientMsg::SubmitResponses { responses, signoff } => {
                submit(state, role, name, responses, signoff)
            }

            ClientMsg::StartGame => match require_host(role) {
                Err(r) => r,
                Ok(()) => match state.start_game() {
                    Ok(reaction) => reaction,
                    Err(e) => Reaction::direct_only(transition_error(e).into()),
                },
            },

            ClientMsg::AdvanceSlide => control_slide(state, role, name, SlideMove::Next),
            ClientMsg::PrevSlide => control_slide(state, role, name, SlideMove::Previous),
            ClientMsg::GotoSlide { index } => {
                control_slide(state, role, name, SlideMove::Goto(index))
            }

            ClientMsg::ArchiveRound => match require_host(role) {
                Err(r) => r,
                Ok(()) => match state.archive_round() {
                    Ok(entries) => Reaction {
                        broadcasts: vec![room_state(state)],
                        effects: vec![Effect::ArchiveRound(entries)],
                        ..Reaction::default()
                    },
                    Err(e) => Reaction::direct_only(transition_error(e).into()),
                },
            },

            ClientMsg::NewRound => host_action(role, |s: &mut GameState| s.new_round(), state),
        }
    }
}

/// A player's submitted answers, aligned to their assigned prompt set.
struct Responses {
    /// One response per prompt in the assigned set (same length, same order).
    items: Vec<String>,
    /// The closing "...and remember:" line.
    signoff: String,
}

struct AssignedPlayer {
    name: String,
    partner: String,
    /// Index of the first matching ID in the immutable room catalog.
    prompt_set_index: usize,
    responses: Option<Responses>,
}

impl AssignedPlayer {
    fn prompt_set<'a>(&self, catalog: &'a [PromptSet]) -> &'a PromptSet {
        &catalog[self.prompt_set_index]
    }
}

struct FinalizedRound {
    entries: Vec<ArchivedEntry>,
    deck: PerformanceDeck,
}

enum Round {
    Lobby(Vec<String>),
    Collecting(Vec<AssignedPlayer>),
    Performing(FinalizedRound),
    Archived(FinalizedRound),
}

impl Round {
    fn phase(&self) -> Phase {
        match self {
            Self::Lobby(_) => Phase::Lobby,
            Self::Collecting(_) => Phase::Collecting,
            Self::Performing(_) => Phase::Performing,
            Self::Archived(_) => Phase::Archived,
        }
    }

    fn wrong_phase(&self) -> TransitionError {
        TransitionError::WrongPhase {
            phase: self.phase(),
        }
    }

    fn player_statuses(&self) -> Vec<PlayerStatus> {
        match self {
            Self::Lobby(names) => names
                .iter()
                .map(|name| PlayerStatus {
                    name: name.clone(),
                    submitted: false,
                })
                .collect(),
            Self::Collecting(players) => players
                .iter()
                .map(|player| PlayerStatus {
                    name: player.name.clone(),
                    submitted: player.responses.is_some(),
                })
                .collect(),
            Self::Performing(round) | Self::Archived(round) => round
                .entries
                .iter()
                .map(|entry| PlayerStatus {
                    name: entry.name.clone(),
                    submitted: true,
                })
                .collect(),
        }
    }

    fn slide_position(&self, catalog: &[PromptSet]) -> (usize, usize) {
        match self {
            Self::Lobby(names) => (
                0,
                performance_deck::projected_length(names.iter().map(|_| 0)),
            ),
            Self::Collecting(players) => {
                let prompt_counts = players
                    .iter()
                    .map(|player| player.prompt_set(catalog).prompts.len());
                (0, performance_deck::projected_length(prompt_counts))
            }
            Self::Performing(round) | Self::Archived(round) => {
                let current = round.deck.current();
                (current.index, current.total)
            }
        }
    }

    /// Navigation checks the controller before the phase. A populated Lobby
    /// has an empty-string controller, so a player using that exact name
    /// reaches the phase check.
    fn navigation_controller(&self) -> Option<&str> {
        match self {
            Self::Lobby(names) => (!names.is_empty()).then_some(""),
            Self::Collecting(players) => players.first().map(|player| player.partner.as_str()),
            Self::Performing(round) | Self::Archived(round) => round.deck.current().controller,
        }
    }
}

/// Errors a transition can reject with. These map to a `ServerMsg::Error` over
/// the socket; nothing here panics.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum TransitionError {
    #[error("action not allowed in the {phase:?} phase")]
    WrongPhase { phase: Phase },
    #[error("the room has no players")]
    NoPlayers,
    #[error("no prompt sets are available to assign")]
    NoPromptSets,
    #[error("player '{0}' was not found in this room")]
    UnknownPlayer(String),
    #[error("a player named '{0}' is already in this room")]
    DuplicatePlayer(String),
    #[error("player name is longer than {MAX_PLAYER_NAME_CHARS} characters")]
    NameTooLong,
    #[error("the roster is limited to {MAX_ROSTER_PLAYERS} players")]
    RosterFull,
    #[error("a response is longer than {MAX_SUBMISSION_CHARS} characters")]
    ResponseTooLong,
    #[error("sign-off is longer than {MAX_SUBMISSION_CHARS} characters")]
    SignoffTooLong,
    #[error("not every player has submitted yet")]
    NotAllSubmitted,
    #[error("slide index {0} is out of range")]
    SlideOutOfRange(usize),
    #[error("expected {expected} responses but got {got}")]
    ResponseCountMismatch { expected: usize, got: usize },
}

/// The authoritative state of one room.
struct GameState {
    code: String,
    /// Prompt sets available to this room (loaded from the DB at room creation).
    prompt_sets: Vec<PromptSet>,
    round: Round,
}

impl GameState {
    fn new(code: impl Into<String>, prompt_sets: Vec<PromptSet>) -> Self {
        Self {
            code: code.into(),
            prompt_sets,
            round: Round::Lobby(Vec::new()),
        }
    }

    // ----- roster management (Lobby only) -------------------------------------

    fn add_player(&mut self, name: &str) -> Result<(), TransitionError> {
        let Round::Lobby(names) = &mut self.round else {
            return Err(self.round.wrong_phase());
        };
        if !register_lobby_player(names, name)? {
            return Err(TransitionError::DuplicatePlayer(name.to_string()));
        }
        Ok(())
    }

    fn remove_player(&mut self, name: &str) -> Result<(), TransitionError> {
        let Round::Lobby(names) = &mut self.round else {
            return Err(self.round.wrong_phase());
        };
        let index = names
            .iter()
            .position(|existing| existing == name)
            .ok_or_else(|| TransitionError::UnknownPlayer(name.to_string()))?;
        names.remove(index);
        Ok(())
    }

    // ----- Lobby -> Collecting ------------------------------------------------

    /// Lock the roster, assign each player a prompt set (round-robin over the
    /// available sets) and their partner (the next player in the ring), and
    /// open submissions.
    fn start_collecting(&mut self) -> Result<(), TransitionError> {
        let Round::Lobby(names) = &self.round else {
            return Err(self.round.wrong_phase());
        };
        if names.is_empty() {
            return Err(TransitionError::NoPlayers);
        }
        if self.prompt_sets.is_empty() {
            return Err(TransitionError::NoPromptSets);
        }

        let players = names
            .iter()
            .enumerate()
            .map(|(index, name)| {
                let slot = index % self.prompt_sets.len();
                let id = self.prompt_sets[slot].id;
                let prompt_set_index = self.prompt_sets[..slot]
                    .iter()
                    .position(|set| set.id == id)
                    .unwrap_or(slot);
                AssignedPlayer {
                    name: name.clone(),
                    partner: names[(index + 1) % names.len()].clone(),
                    prompt_set_index,
                    responses: None,
                }
            })
            .collect();
        self.round = Round::Collecting(players);
        Ok(())
    }

    // ----- submissions (Collecting) -------------------------------------------

    /// Record a player's responses. The number of response items must match the
    /// number of prompts in their assigned set. Each response and the sign-off
    /// are capped at [`MAX_SUBMISSION_CHARS`].
    fn submit_responses(
        &mut self,
        name: &str,
        items: Vec<String>,
        signoff: String,
    ) -> Result<(), TransitionError> {
        let Round::Collecting(players) = &mut self.round else {
            return Err(self.round.wrong_phase());
        };
        let player = players
            .iter_mut()
            .find(|player| player.name == name)
            .ok_or_else(|| TransitionError::UnknownPlayer(name.to_string()))?;

        let expected = player.prompt_set(&self.prompt_sets).prompts.len();
        if items.len() != expected {
            return Err(TransitionError::ResponseCountMismatch {
                expected,
                got: items.len(),
            });
        }
        if items
            .iter()
            .any(|item| item.chars().count() > MAX_SUBMISSION_CHARS)
        {
            return Err(TransitionError::ResponseTooLong);
        }
        if signoff.chars().count() > MAX_SUBMISSION_CHARS {
            return Err(TransitionError::SignoffTooLong);
        }

        player.responses = Some(Responses { items, signoff });
        Ok(())
    }

    // ----- Collecting -> Performing -------------------------------------------

    fn start_game(&mut self) -> Result<Reaction, TransitionError> {
        let Round::Collecting(players) = &self.round else {
            return Err(self.round.wrong_phase());
        };
        if players.is_empty() || players.iter().any(|player| player.responses.is_none()) {
            return Err(TransitionError::NotAllSubmitted);
        }
        let entries: Vec<_> = players
            .iter()
            .map(|player| {
                let set = player.prompt_set(&self.prompt_sets);
                let responses = player
                    .responses
                    .as_ref()
                    .expect("all players have submitted");
                ArchivedEntry {
                    name: player.name.clone(),
                    partner: Some(player.partner.clone()),
                    prompt_set_id: Some(set.id),
                    prompts: set.prompts.clone(),
                    responses: responses.items.clone(),
                    signoff: responses.signoff.clone(),
                }
            })
            .collect();
        let deck = PerformanceDeck::new(&entries);
        let current = deck.current();
        let started = ServerMsg::GameStarted {
            total_slides: current.total,
        };
        let slide = slide_changed(current);
        let effect = Effect::SaveFinalResponses(entries.clone());
        self.round = Round::Performing(FinalizedRound { entries, deck });
        Ok(Reaction {
            broadcasts: vec![started, slide, room_state(self)],
            effects: vec![effect],
            ..Reaction::default()
        })
    }

    // ----- carousel control (Performing) --------------------------------------

    fn navigate(&mut self, movement: SlideMove) -> Result<CurrentSlide<'_>, TransitionError> {
        match &mut self.round {
            Round::Performing(round) => round.deck.navigate(movement),
            other => Err(other.wrong_phase()),
        }
    }

    // ----- archive + reset ----------------------------------------------------

    /// Preserve the finalized round and its slide cursor through archive.
    fn archive_round(&mut self) -> Result<Vec<ArchivedEntry>, TransitionError> {
        match std::mem::replace(&mut self.round, Round::Lobby(Vec::new())) {
            Round::Performing(round) => {
                let entries = round.entries.clone();
                self.round = Round::Archived(round);
                Ok(entries)
            }
            other => {
                let error = other.wrong_phase();
                self.round = other;
                Err(error)
            }
        }
    }

    /// Start a fresh round: clear the roster and return to the Lobby. Allowed
    /// only after a round has been archived (mirrors archive-then-new-round).
    fn new_round(&mut self) -> Result<(), TransitionError> {
        if !matches!(self.round, Round::Archived(_)) {
            return Err(self.round.wrong_phase());
        }
        self.round = Round::Lobby(Vec::new());
        Ok(())
    }
}

/// Apply the Lobby roster limits and return whether the name was added.
fn register_lobby_player(names: &mut Vec<String>, name: &str) -> Result<bool, TransitionError> {
    if name.chars().count() > MAX_PLAYER_NAME_CHARS {
        return Err(TransitionError::NameTooLong);
    }
    if names.iter().any(|existing| existing == name) {
        return Ok(false);
    }
    if names.len() >= MAX_ROSTER_PLAYERS {
        return Err(TransitionError::RosterFull);
    }
    names.push(name.to_string());
    Ok(true)
}

/// Validate a join, self-register a new lobby player, and capture the snapshot
/// for an accepted connection.
fn join(
    state: &mut GameState,
    host_token: &str,
    requested: Role,
    join_name: Option<String>,
    token: Option<String>,
) -> Reaction {
    if requested.is_host() && token.as_deref() != Some(host_token) {
        return Reaction::join_rejected(IntentRejection {
            code: ErrorCode::Forbidden,
            message: "invalid or missing host token".into(),
        });
    }

    let self_added = match (&mut state.round, requested, join_name.as_deref()) {
        (Round::Lobby(names), Role::Player, Some(name)) => {
            match register_lobby_player(names, name) {
                Ok(added) => added,
                Err(e) => return Reaction::join_rejected(transition_error(e)),
            }
        }
        _ => false,
    };

    let snapshot = [room_state(state), progress(state)];
    let final_event = match (&state.round, requested) {
        (Round::Collecting(players), Role::Player) => join_name.as_deref().and_then(|name| {
            let player = players.iter().find(|player| player.name == name)?;
            Some(ServerMsg::Assignment {
                partner: player.partner.clone(),
                prompts: player.prompt_set(&state.prompt_sets).prompts.clone(),
            })
        }),
        (Round::Performing(round), _) => Some(slide_changed(round.deck.current())),
        _ => None,
    };

    // If a new player just appeared on the roster, let everyone (host/display) see it.
    let broadcasts = if self_added {
        snapshot.to_vec()
    } else {
        vec![]
    };

    Reaction {
        broadcasts,
        direct: DirectReply::JoinAccepted(Box::new(AcceptedJoin {
            identity: AcknowledgedIdentity {
                role: requested,
                name: join_name,
            },
            snapshot,
            final_event,
        })),
        ..Reaction::default()
    }
}

/// Run a host-only mutation that, on success, broadcasts room state + progress.
fn host_action<F>(role: Role, f: F, state: &mut GameState) -> Reaction
where
    F: FnOnce(&mut GameState) -> Result<(), TransitionError>,
{
    if let Err(r) = require_host(role) {
        return r;
    }
    match f(state) {
        Ok(()) => Reaction {
            broadcasts: vec![room_state(state), progress(state)],
            ..Reaction::default()
        },
        Err(e) => Reaction::direct_only(transition_error(e).into()),
    }
}

/// May this connection move the carousel right now? The host always can; a
/// player may move only while they are the controller of the current slide.
fn may_control(state: &GameState, role: Role, name: Option<&str>) -> bool {
    if role.is_host() {
        return true;
    }
    role == Role::Player && name.is_some() && name == state.round.navigation_controller()
}

/// Run a carousel move (host or the current reader), broadcasting the change.
fn control_slide(
    state: &mut GameState,
    role: Role,
    name: Option<&str>,
    movement: SlideMove,
) -> Reaction {
    if !may_control(state, role, name) {
        return Reaction::direct_only(ServerMsg::Error {
            code: ErrorCode::Forbidden,
            message: "only the host or the current reader can move the carousel".into(),
        });
    }
    match state.navigate(movement) {
        Ok(current) => Reaction {
            broadcasts: vec![slide_changed(current), room_state(state)],
            ..Reaction::default()
        },
        Err(e) => Reaction::direct_only(transition_error(e).into()),
    }
}

/// Handle a player's submission.
fn submit(
    state: &mut GameState,
    role: Role,
    name: Option<&str>,
    responses: Vec<String>,
    signoff: String,
) -> Reaction {
    // Only a joined player may submit, and only for their own name.
    let player_name = match (role, name) {
        (Role::Player, Some(n)) => n.to_string(),
        _ => {
            return Reaction::direct_only(ServerMsg::Error {
                code: ErrorCode::Forbidden,
                message: "only a joined player may submit responses".into(),
            })
        }
    };

    match state.submit_responses(&player_name, responses, signoff) {
        Ok(()) => Reaction {
            broadcasts: vec![progress(state), room_state(state)],
            ..Reaction::default()
        },
        Err(e) => Reaction::direct_only(transition_error(e).into()),
    }
}

fn require_host(role: Role) -> Result<(), Reaction> {
    if role.is_host() {
        Ok(())
    } else {
        Err(Reaction::direct_only(ServerMsg::Error {
            code: ErrorCode::Forbidden,
            message: "this action is host-only".into(),
        }))
    }
}

// ---------------------------------------------------------------------------
// Message builders
// ---------------------------------------------------------------------------

fn snapshot(state: &GameState) -> RoomSnapshot {
    let (current_slide, total_slides) = state.round.slide_position(&state.prompt_sets);
    RoomSnapshot {
        code: state.code.clone(),
        phase: state.round.phase(),
        players: state.round.player_statuses(),
        current_slide,
        total_slides,
    }
}

fn room_state(state: &GameState) -> ServerMsg {
    ServerMsg::RoomState {
        room: snapshot(state),
    }
}

fn progress(state: &GameState) -> ServerMsg {
    let players = state.round.player_statuses();
    ServerMsg::SubmissionProgress {
        submitted: players.iter().filter(|player| player.submitted).count(),
        total: players.len(),
        players,
    }
}

fn slide_changed(current: CurrentSlide<'_>) -> ServerMsg {
    ServerMsg::SlideChanged {
        index: current.index,
        total_slides: current.total,
        slide: current.slide.clone(),
        controller: current.controller.map(str::to_owned),
    }
}

fn transition_error(e: TransitionError) -> IntentRejection {
    IntentRejection {
        code: ErrorCode::InvalidTransition,
        message: e.to_string(),
    }
}
