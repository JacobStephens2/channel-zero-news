//! End-to-end test of the full game flow over real WebSockets:
//! create room (REST) -> host adds players -> open submissions -> players
//! submit -> start game -> advance slides -> archive. Exercises host/player/
//! display roles and server-side host enforcement against the live router.
//! Also covers rejected joins and closing a socket that stops reading its
//! direct replies.

use std::time::Duration;

use channel_zero::app::{build_router, AppState};
use channel_zero::protocol::{ClientMsg, ErrorCode, Role, ServerMsg};
use channel_zero::state::{Phase, PromptSet, Slide, MAX_PLAYER_NAME_CHARS, MAX_ROSTER_PLAYERS};
use channel_zero::ws::MAX_INPUT_SIZE;
use futures_util::{SinkExt, StreamExt};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

#[path = "common/mod.rs"]
mod common;

use common::{connect, create_room, join, recv_until, send};

fn prompt_sets() -> Vec<PromptSet> {
    vec![PromptSet {
        id: 1,
        name: "Test".into(),
        author: "Eric".into(),
        prompts: vec!["one ".into(), "two ".into(), "three ".into()],
    }]
}

async fn spawn_server() -> String {
    let state = AppState::in_memory(prompt_sets());
    let app = build_router(state, "static");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("{addr}")
}

#[tokio::test]
async fn client_native_modules_are_served_without_a_build_step() {
    let addr = spawn_server().await;
    let http = reqwest::Client::new();
    let index = http.get(format!("http://{addr}/")).send().await.unwrap();
    assert!(index.status().is_success());
    let html = index.text().await.unwrap();
    assert!(html.contains("<script type=\"module\">"));
    for (path, source) in [
        (
            "room-session.mjs",
            include_str!("../static/room-session.mjs"),
        ),
        (
            "player-round-participation.mjs",
            include_str!("../static/player-round-participation.mjs"),
        ),
        (
            "performance-stage.mjs",
            include_str!("../static/performance-stage.mjs"),
        ),
    ] {
        assert!(html.contains(&format!("from \"./{path}\"")));
        let module = http
            .get(format!("http://{addr}/{path}"))
            .send()
            .await
            .unwrap();
        assert!(module.status().is_success(), "{path}");
        let content_type = module.headers()["content-type"].to_str().unwrap();
        assert!(
            content_type.starts_with("text/javascript")
                || content_type.starts_with("application/javascript"),
            "{path}: {content_type}"
        );
        assert_eq!(module.text().await.unwrap(), source, "{path}");
    }
}

#[tokio::test]
async fn full_game_over_websocket() {
    let addr = spawn_server().await;

    // ---- create a room over REST ----
    let (code, host_token) = create_room(&addr).await;

    // ---- host joins ----
    let mut host = join(
        &addr,
        &ClientMsg::JoinRoom {
            code: code.clone(),
            role: Role::Host,
            name: None,
            token: Some(host_token.clone()),
        },
    )
    .await;

    // ---- host builds the roster ----
    for name in ["Ann", "Bo"] {
        send(&mut host, &ClientMsg::AddPlayer { name: name.into() }).await;
    }
    // wait until both players are visible
    recv_until(
        &mut host,
        |m| matches!(m, ServerMsg::RoomState { room } if room.players.len() == 2),
    )
    .await;

    // ---- display screen joins (read-only) ----
    let mut display = join(
        &addr,
        &ClientMsg::JoinRoom {
            code: code.clone(),
            role: Role::Display,
            name: None,
            token: None,
        },
    )
    .await;

    // ---- a display screen must NOT be able to drive the game ----
    send(&mut display, &ClientMsg::StartCollecting).await;
    let err = recv_until(&mut display, |m| matches!(m, ServerMsg::Error { .. })).await;
    assert!(
        matches!(err, ServerMsg::Error { code, .. } if code == channel_zero::protocol::ErrorCode::Forbidden)
    );

    // ---- host opens submissions ----
    send(&mut host, &ClientMsg::StartCollecting).await;
    recv_until(
        &mut host,
        |m| matches!(m, ServerMsg::RoomState { room } if room.phase == Phase::Collecting),
    )
    .await;

    // ---- players join and submit ----
    for name in ["Ann", "Bo"] {
        let mut player = connect(&addr).await;
        send(
            &mut player,
            &ClientMsg::JoinRoom {
                code: code.clone(),
                role: Role::Player,
                name: Some(name.into()),
                token: None,
            },
        )
        .await;
        // player receives their assignment (partner + prompts)
        let assignment =
            recv_until(&mut player, |m| matches!(m, ServerMsg::Assignment { .. })).await;
        let prompt_count = match assignment {
            ServerMsg::Assignment { prompts, .. } => prompts.len(),
            _ => unreachable!(),
        };
        assert_eq!(prompt_count, 3);
        send(
            &mut player,
            &ClientMsg::SubmitResponses {
                responses: vec!["aa".into(), "bb".into(), "cc".into()],
                signoff: "stay classy".into(),
            },
        )
        .await;
        // confirm the server accepted it (no error before progress)
        recv_until(&mut player, |m| {
            matches!(
                m,
                ServerMsg::SubmissionProgress { .. } | ServerMsg::RoomState { .. }
            )
        })
        .await;
    }

    // ---- display sees everyone submitted ----
    recv_until(&mut display, |m| {
        matches!(m, ServerMsg::SubmissionProgress { submitted, total, .. } if submitted == total && *total == 2)
    })
    .await;

    // ---- host starts the game ----
    send(&mut host, &ClientMsg::StartGame).await;
    let started = recv_until(&mut host, |m| matches!(m, ServerMsg::GameStarted { .. })).await;
    let total_slides = match started {
        ServerMsg::GameStarted { total_slides } => total_slides,
        _ => unreachable!(),
    };
    // rules(1) + per player [intro, greeting, 3 prompts, signoff]=6 + credits + blank
    assert_eq!(total_slides, 1 + 2 * 6 + 2);

    // the display should see the first slide (the rules)
    let slide0 = recv_until(
        &mut display,
        |m| matches!(m, ServerMsg::SlideChanged { index, .. } if *index == 0),
    )
    .await;
    assert!(matches!(
        slide0,
        ServerMsg::SlideChanged {
            slide: Slide::Rules,
            ..
        }
    ));

    // ---- host advances the carousel; display follows ----
    send(&mut host, &ClientMsg::AdvanceSlide).await;
    recv_until(&mut display, |m| {
        matches!(m, ServerMsg::SlideChanged { index: 1, .. })
    })
    .await;

    // ---- host archives the round ----
    send(&mut host, &ClientMsg::ArchiveRound).await;
    recv_until(
        &mut host,
        |m| matches!(m, ServerMsg::RoomState { room } if room.phase == Phase::Archived),
    )
    .await;
}

#[tokio::test]
async fn host_join_with_bad_token_is_rejected() {
    let addr = spawn_server().await;
    let (code, _host_token) = create_room(&addr).await;

    let mut host = connect(&addr).await;
    send(
        &mut host,
        &ClientMsg::JoinRoom {
            code,
            role: Role::Host,
            name: None,
            token: Some("totally-wrong".into()),
        },
    )
    .await;
    let err = recv_until(&mut host, |m| matches!(m, ServerMsg::Error { .. })).await;
    assert!(
        matches!(err, ServerMsg::Error { code, .. } if code == channel_zero::protocol::ErrorCode::Forbidden)
    );
}

#[tokio::test]
async fn joining_unknown_room_errors() {
    let addr = spawn_server().await;
    let mut ws = connect(&addr).await;
    send(
        &mut ws,
        &ClientMsg::JoinRoom {
            code: "ZZZZ".into(),
            role: Role::Display,
            name: None,
            token: None,
        },
    )
    .await;
    let err = recv_until(&mut ws, |m| matches!(m, ServerMsg::Error { .. })).await;
    assert!(
        matches!(err, ServerMsg::Error { code, .. } if code == channel_zero::protocol::ErrorCode::UnknownRoom)
    );
}

#[tokio::test]
async fn replay_cannot_change_the_acknowledged_identity() {
    let addr = spawn_server().await;
    let (code, _) = create_room(&addr).await;
    let mut player = join(
        &addr,
        &ClientMsg::JoinRoom {
            code: code.clone(),
            role: Role::Player,
            name: Some("Ann".into()),
            token: None,
        },
    )
    .await;
    send(
        &mut player,
        &ClientMsg::JoinRoom {
            code,
            role: Role::Player,
            name: Some("Bo".into()),
            token: None,
        },
    )
    .await;
    let reply = recv_until(&mut player, |m| {
        matches!(m, ServerMsg::Joined { .. } | ServerMsg::Error { .. })
    })
    .await;
    assert!(
        matches!(
            reply,
            ServerMsg::Error {
                code: channel_zero::protocol::ErrorCode::Forbidden,
                ..
            }
        ),
        "{reply:?}"
    );
    send(&mut player, &ClientMsg::Ping).await;
    recv_until(&mut player, |m| matches!(m, ServerMsg::Pong)).await;
}

#[tokio::test]
async fn same_identity_assignment_replay_over_websocket() {
    let addr = spawn_server().await;
    let (code, token) = create_room(&addr).await;
    let mut host = join(
        &addr,
        &ClientMsg::JoinRoom {
            code: code.clone(),
            role: Role::Host,
            name: None,
            token: Some(token),
        },
    )
    .await;
    let ann_join = ClientMsg::JoinRoom {
        code: code.clone(),
        role: Role::Player,
        name: Some("Ann".into()),
        token: None,
    };
    let mut ann = join(&addr, &ann_join).await;
    let _bo = join(
        &addr,
        &ClientMsg::JoinRoom {
            code,
            role: Role::Player,
            name: Some("Bo".into()),
            token: None,
        },
    )
    .await;
    send(&mut host, &ClientMsg::StartCollecting).await;
    recv_until(
        &mut host,
        |m| matches!(m, ServerMsg::RoomState { room } if room.phase == Phase::Collecting),
    )
    .await;
    for _ in 0..2 {
        send(&mut ann, &ann_join).await;
        recv_until(&mut ann, |m| matches!(m, ServerMsg::Joined { .. })).await;
        assert!(
            matches!(recv_until(&mut ann, |_| true).await, ServerMsg::RoomState { room } if room.phase == Phase::Collecting)
        );
        assert!(matches!(
            recv_until(&mut ann, |_| true).await,
            ServerMsg::SubmissionProgress { total: 2, .. }
        ));
        assert!(
            matches!(recv_until(&mut ann, |_| true).await, ServerMsg::Assignment { partner, prompts } if partner == "Bo" && prompts.len() == 3)
        );
    }
}

#[tokio::test]
async fn first_frame_conversion_preserves_errors_and_termination() {
    let addr = spawn_server().await;
    for (frame, error) in [
        (Message::Binary(vec![1]), None),
        (
            Message::Text("{".into()),
            Some(channel_zero::protocol::ErrorCode::NotJoined),
        ),
        (
            Message::Text(r#"{"type":"ping"}"#.into()),
            Some(channel_zero::protocol::ErrorCode::NotJoined),
        ),
    ] {
        let mut socket = connect(&addr).await;
        socket.send(frame).await.unwrap();
        if let Some(expected) = error {
            assert!(
                matches!(recv_until(&mut socket, |_| true).await, ServerMsg::Error { code, .. } if code == expected)
            );
        }
        let last = tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .expect("rejected attempt stayed open");
        assert!(
            !matches!(last, Some(Ok(Message::Text(_)))),
            "rejection sent extra JSON: {last:?}"
        );
    }
}

/// Unread rejoins sent before the test switches to pings. With a full roster
/// each rejoin queues about 100 KB of replies, so 1,000 overrun the socket
/// buffers many times over, yet a server that never closes the socket holds
/// only about 100 MB before this test fails.
const UNREAD_REJOINS: usize = 1_000;

/// A distinct roster name of `MAX_PLAYER_NAME_CHARS` characters, almost all
/// four bytes long, so a full roster makes each room state reply large.
fn longest_name(i: usize) -> String {
    let prefix = format!("{i:02}");
    let fill = MAX_PLAYER_NAME_CHARS - prefix.len();
    prefix + &"\u{1F4FA}".repeat(fill)
}

fn is_full_roster(msg: &ServerMsg) -> bool {
    matches!(msg, ServerMsg::RoomState { room } if room.players.len() == MAX_ROSTER_PLAYERS)
}

#[tokio::test]
async fn a_socket_that_stops_reading_is_closed_while_the_room_serves_others() {
    let addr = spawn_server().await;
    let (code, host_token) = create_room(&addr).await;

    let mut host = join(
        &addr,
        &ClientMsg::JoinRoom {
            code: code.clone(),
            role: Role::Host,
            name: None,
            token: Some(host_token),
        },
    )
    .await;
    for i in 0..MAX_ROSTER_PLAYERS {
        let name = longest_name(i);
        send(&mut host, &ClientMsg::AddPlayer { name }).await;
    }
    recv_until(&mut host, is_full_roster).await;

    // A display join replies directly with joined, room state and progress.
    let display_join = ClientMsg::JoinRoom {
        code: code.clone(),
        role: Role::Display,
        name: None,
        token: None,
    };
    let mut stalled = join(&addr, &display_join).await;

    // Keep sending without ever reading again, until the server closes the
    // socket and a send fails.
    let rejoin = Message::Text(serde_json::to_string(&display_join).unwrap());
    let ping = Message::Text(serde_json::to_string(&ClientMsg::Ping).unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut sent = 0;
    loop {
        let frame = if sent < UNREAD_REJOINS {
            rejoin.clone()
        } else {
            ping.clone()
        };
        if stalled.send(frame).await.is_err() {
            break;
        }
        sent += 1;
        assert!(
            Instant::now() < deadline,
            "the server kept the socket open after {sent} intents whose replies were never read"
        );
        if sent >= UNREAD_REJOINS {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    // The room still answers its host and admits a new socket.
    send(&mut host, &ClientMsg::Ping).await;
    recv_until(&mut host, |m| matches!(m, ServerMsg::Pong)).await;
    let mut display = join(&addr, &display_join).await;
    recv_until(&mut display, is_full_roster).await;
}

/// Reads until the socket closes, failing if a `Pong` arrives first: an
/// oversized ping must be dropped unanswered, not parsed and answered.
async fn closed_without_pong(ws: &mut common::Ws) {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let frame = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("oversized input left the socket open");
        match frame {
            Some(Ok(Message::Text(text))) => {
                let msg: ServerMsg = serde_json::from_str(&text).unwrap();
                assert!(
                    !matches!(msg, ServerMsg::Pong),
                    "oversized ping was answered"
                );
            }
            Some(Ok(Message::Close(_)) | Err(_)) | None => return,
            Some(Ok(_)) => {}
        }
    }
}

#[tokio::test]
async fn websocket_caps_input_at_64_kib_and_replies_with_a_fixed_parse_error() {
    use tokio_tungstenite::tungstenite::protocol::frame::{
        coding::{Data, OpCode},
        Frame,
    };

    let addr = spawn_server().await;
    let (code, _) = create_room(&addr).await;
    let display_join = ClientMsg::JoinRoom {
        code,
        role: Role::Display,
        name: None,
        token: None,
    };

    // A parse error after admission gets one fixed reply. Serde's own error
    // text would name the rejected variant and list the expected intents, so
    // the exact reply must be the fixed message and nothing else.
    let mut ws = join(&addr, &display_join).await;
    ws.send(Message::Text(r#"{"type":"leak_probe"}"#.into()))
        .await
        .unwrap();
    let err = recv_until(&mut ws, |m| matches!(m, ServerMsg::Error { .. })).await;
    assert_eq!(
        err,
        ServerMsg::Error {
            code: ErrorCode::BadRequest,
            message: "could not parse message".into(),
        }
    );

    // A valid intent padded with trailing spaces to exactly 64 KiB is still
    // accepted, so the cap is a maximum, not an approximation of one.
    assert_eq!(MAX_INPUT_SIZE, 64 * 1024);
    let ping = r#"{"type":"ping"}"#;
    let at_limit = format!("{ping}{}", " ".repeat(MAX_INPUT_SIZE - ping.len()));
    assert_eq!(at_limit.len(), MAX_INPUT_SIZE);
    ws.send(Message::Text(at_limit)).await.unwrap();
    recv_until(&mut ws, |m| matches!(m, ServerMsg::Pong)).await;

    // One byte over the cap in a single frame closes the socket unanswered.
    let over_limit = format!("{ping}{}", " ".repeat(MAX_INPUT_SIZE + 1 - ping.len()));
    ws.send(Message::Text(over_limit.clone())).await.unwrap();
    closed_without_pong(&mut ws).await;

    // The message cap also stops a fragmented message whose frames are each
    // under the cap but whose assembled message is over it.
    let mut ws = join(&addr, &display_join).await;
    let payload = over_limit.into_bytes();
    let split = payload.len() / 2;
    ws.send(Message::Frame(Frame::message(
        payload[..split].to_vec(),
        OpCode::Data(Data::Text),
        false,
    )))
    .await
    .unwrap();
    ws.send(Message::Frame(Frame::message(
        payload[split..].to_vec(),
        OpCode::Data(Data::Continue),
        true,
    )))
    .await
    .unwrap();
    closed_without_pong(&mut ws).await;
}
