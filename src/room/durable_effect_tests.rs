use std::{sync::Arc, time::Duration};

use futures_util::future::BoxFuture;
use tokio::sync::{mpsc, oneshot};

use super::DurableEffectWriter;
use crate::client_address::ClientAddress;
use crate::protocol::{ClientMsg, ErrorCode, Role, ServerMsg};
use crate::registry::{NewRoom, Registry};
use crate::room_game::Effect;
use crate::state::{ArchivedEntry, Phase, PromptSet};
use crate::test_connection::{bounded, join, Connection};

struct GatedWriter {
    calls: mpsc::UnboundedSender<PendingWrite>,
}

struct PendingWrite {
    room_code: String,
    effect: Effect,
    release: oneshot::Sender<()>,
    completion: oneshot::Receiver<()>,
}

impl DurableEffectWriter for GatedWriter {
    fn write<'a>(&'a mut self, room_code: &'a str, effect: Effect) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let (release, released) = oneshot::channel();
            let (finish, completion) = oneshot::channel();
            self.calls
                .send(PendingWrite {
                    room_code: room_code.into(),
                    effect,
                    release,
                    completion,
                })
                .unwrap();
            // Only a released write completes. Dropping the future closes the
            // completion channel without sending.
            released.await.unwrap();
            let _ = finish.send(());
        })
    }
}

async fn submitted_round(writer: GatedWriter) -> (Arc<Registry>, NewRoom, Connection, Connection) {
    let registry = Registry::new();
    let room = registry
        .create_room_with_writer(
            ClientAddress::NO_PEER,
            vec![PromptSet {
                id: 42,
                name: "News".into(),
                author: "Eric".into(),
                prompts: vec!["Headline".into()],
            }],
            Some(Box::new(writer)),
        )
        .await
        .unwrap();
    let mut host = Connection::admit(&registry, join(&room, Role::Host, None)).await;
    host.send(ClientMsg::AddPlayer { name: "Ann".into() }).await;
    host.send(ClientMsg::StartCollecting).await;
    expect_phase(&mut host, Phase::Collecting).await;

    let mut player = Connection::admit(&registry, join(&room, Role::Player, Some("Ann"))).await;
    assert_eq!(
        player.recv().await,
        ServerMsg::Assignment {
            partner: "Ann".into(),
            prompts: vec!["Headline".into()],
        }
    );
    player
        .send(ClientMsg::SubmitResponses {
            responses: vec!["Response".into()],
            signoff: "Signoff".into(),
        })
        .await;
    for connection in [&mut host, &mut player] {
        connection
            .until(|message| matches!(message, ServerMsg::SubmissionProgress { submitted: 1, .. }))
            .await;
        expect_phase(connection, Phase::Collecting).await;
    }
    (registry, room, host, player)
}

async fn expect_phase(connection: &mut Connection, phase: Phase) {
    connection
        .until(|message| matches!(message, ServerMsg::RoomState { room } if room.phase == phase))
        .await;
}

async fn expect_performance(connection: &mut Connection) {
    assert!(matches!(
        connection.recv().await,
        ServerMsg::GameStarted { .. }
    ));
    assert!(matches!(
        connection.recv().await,
        ServerMsg::SlideChanged { index: 0, .. }
    ));
    assert!(matches!(
        connection.recv().await,
        ServerMsg::RoomState { room } if room.phase == Phase::Performing
    ));
}

async fn expect_no_outgoing_message(connection: &mut Connection) {
    // The tests use paused time. Ready input and output can run before this
    // deadline advances, even though the writer's release gate stays closed.
    let next_message = tokio::time::timeout(Duration::from_millis(1), connection.blocked()).await;
    if let Ok(message) = next_message {
        panic!("unexpected message while the writer is gated: {message:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn round_broadcasts_arrive_before_writes_complete_and_pong_follows_both() {
    let (calls, mut writes) = mpsc::unbounded_channel();
    let (registry, room, mut host, mut player) = submitted_round(GatedWriter { calls }).await;
    let mut display = Connection::admit(&registry, join(&room, Role::Display, None)).await;
    let entries = vec![ArchivedEntry {
        name: "Ann".into(),
        partner: Some("Ann".into()),
        prompt_set_id: Some(42),
        prompts: vec!["Headline".into()],
        responses: vec!["Response".into()],
        signoff: "Signoff".into(),
    }];

    host.send(ClientMsg::StartGame).await;
    let save = bounded(writes.recv()).await.unwrap();
    assert_eq!(save.room_code, room.code);
    assert_eq!(save.effect, Effect::SaveFinalResponses(entries.clone()));
    for connection in [&mut host, &mut player, &mut display] {
        expect_performance(connection).await;
    }

    host.send(ClientMsg::ArchiveRound).await;
    host.send(ClientMsg::Ping).await;
    expect_no_outgoing_message(&mut host).await;
    assert!(matches!(
        writes.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    save.release.send(()).unwrap();
    bounded(save.completion).await.unwrap();

    let archive = bounded(writes.recv()).await.unwrap();
    assert_eq!(archive.room_code, room.code);
    assert_eq!(archive.effect, Effect::ArchiveRound(entries));
    for connection in [&mut host, &mut player, &mut display] {
        assert!(matches!(
            connection.recv().await,
            ServerMsg::RoomState { room } if room.phase == Phase::Archived
        ));
    }
    expect_no_outgoing_message(&mut host).await;
    archive.release.send(()).unwrap();
    bounded(archive.completion).await.unwrap();
    assert_eq!(host.recv().await, ServerMsg::Pong);
}

#[tokio::test(start_paused = true)]
async fn removal_drops_pending_write_and_ends_admitted_connections() {
    let (calls, mut writes) = mpsc::unbounded_channel();
    let (registry, room, mut host, mut player) = submitted_round(GatedWriter { calls }).await;
    let handle = registry.get(&room.code).await.unwrap();

    host.send(ClientMsg::StartGame).await;
    let save = bounded(writes.recv()).await.unwrap();
    assert!(matches!(save.effect, Effect::SaveFinalResponses(_)));
    for connection in [&mut host, &mut player] {
        expect_performance(connection).await;
    }
    host.send(ClientMsg::ArchiveRound).await;
    host.send(ClientMsg::Ping).await;
    expect_no_outgoing_message(&mut host).await;

    assert!(registry.remove(&room.code).await);
    assert!(bounded(save.completion).await.is_err());
    assert!(save.release.is_closed());
    bounded(handle.closed()).await;
    assert!(bounded(writes.recv()).await.is_none());
    for connection in [&mut host, &mut player] {
        assert!(matches!(
            connection.recv().await,
            ServerMsg::Error {
                code: ErrorCode::UnknownRoom,
                ..
            }
        ));
        connection.ended().await;
        assert!(connection.input.as_ref().unwrap().is_closed());
    }
}
