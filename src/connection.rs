//! One socket's Room connection: admission, acknowledged identity, snapshot
//! prefixes, bounded delivery and termination. Transport adapters supply only
//! framed events and a server-event sink; the actor owns game state.

mod replies;

use std::sync::Arc;
use std::time::Duration;

use futures_util::{FutureExt, Sink, SinkExt, Stream, StreamExt};
use tokio::sync::{broadcast, mpsc::error::TryRecvError};

use crate::protocol::{ClientMsg, ErrorCode, Role, ServerMsg};
use crate::registry::{OpenSocketError, Registry};
use crate::room::{Command, RoomHandle};
use crate::room_game::AcknowledgedIdentity;

#[cfg(test)]
pub(crate) use replies::channel as reply_channel;
pub(crate) use replies::ReplySender;
use replies::{Reply, ReplyReceiver};

/// Bound the final removal error even when an earlier socket write is stalled.
const REMOVAL_WRITE_GRACE: Duration = Duration::from_secs(1);

/// Transport-neutral frame classification. Stream end or an error ends input;
/// non-text frames end initial admission and are ignored after admission.
pub enum Incoming {
    Intent(ClientMsg),
    /// Text that did not parse. Carries no parser detail, so none can reach
    /// the fixed parse-error reply.
    MalformedText,
    NonText,
}

struct Identity {
    code: String,
    acknowledged: AcknowledgedIdentity,
}

impl Identity {
    fn conflicts(&self, intent: &ClientMsg) -> bool {
        matches!(intent, ClientMsg::JoinRoom { code, role, name, .. }
            if code != &self.code
                || role != &self.acknowledged.role
                || name != &self.acknowledged.name)
    }
}

/// Run one attempt. Completion or cancellation drops both adapters and the
/// registry's socket guard. No forwarding task outlives this future.
pub async fn run<I, O, E>(registry: Arc<Registry>, incoming: I, outgoing: O)
where
    I: Stream<Item = Result<Incoming, E>>,
    O: Sink<ServerMsg>,
{
    futures_util::pin_mut!(incoming, outgoing);
    let join = match incoming.next().await {
        Some(Ok(Incoming::Intent(join @ ClientMsg::JoinRoom { .. }))) => join,
        Some(Ok(Incoming::Intent(_) | Incoming::MalformedText)) => {
            let _ = outgoing
                .send(error(
                    ErrorCode::NotJoined,
                    "first message must be join_room",
                ))
                .await;
            return;
        }
        _ => return,
    };
    let ClientMsg::JoinRoom { code, token, .. } = &join else {
        unreachable!()
    };
    // Checked before the cap, while the room actor still authorizes the join.
    // A full room otherwise refuses its host along with everyone else.
    let (handle, socket) = match registry.open_socket(code, token.as_deref()).await {
        Ok(opened) => opened,
        Err(refusal) => {
            let refusal = match refusal {
                OpenSocketError::UnknownRoom => {
                    error(ErrorCode::UnknownRoom, format!("no room with code {code}"))
                }
                OpenSocketError::AtSocketLimit => error(
                    ErrorCode::RoomFull,
                    format!("room {code} has too many open sockets"),
                ),
            };
            let _ = outgoing.send(refusal).await;
            return;
        }
    };
    let (direct_tx, mut direct_rx) = replies::channel();
    let overflowed = direct_rx.overflowed();
    let removed = {
        let session = async {
            // The actor reads initial identity from JoinRoom, never these dispatch
            // fields. Only its successful acknowledgement establishes authority.
            if handle
                .dispatch(Command {
                    intent: join,
                    role: Role::Display,
                    name: None,
                    replies: direct_tx.clone(),
                })
                .await
                .is_err()
            {
                return;
            }
            let Some(first) = direct_rx.recv().await else {
                return;
            };
            let accepted = match first {
                Reply::JoinAccepted(accepted) => accepted,
                Reply::JoinRejected(message) => {
                    let _ = outgoing.send(message).await;
                    return;
                }
                Reply::Ordinary(_) | Reply::SnapshotEnd(_) => return,
            };
            let identity = Identity {
                code: handle.code.clone(),
                acknowledged: accepted.identity.clone(),
            };
            let (joined, events) = accepted.into_joined();
            if identity.acknowledged.role.is_host() {
                socket.host_joined();
            }
            // Preserve handshake backpressure: do not read later input before the
            // first acknowledgement has been written.
            if outgoing.send(joined).await.is_err() {
                return;
            }
            tokio::select! {
                biased;
                () = forward_input(&mut incoming, &handle, &identity, direct_tx) => {},
                () = deliver(direct_rx, events, &mut outgoing) => {},
            }
        };
        tokio::select! {
            // Sticky overflow wins even when another terminal event is ready.
            biased;
            () = overflowed => false,
            () = handle.closed() => true,
            () = session => handle.closed().now_or_never().is_some(),
        }
    };
    if removed {
        // The session future is dropped before borrowing the sink again.
        // Removal is terminal: no queued snapshot or broadcast follows this.
        let _ = tokio::time::timeout(
            REMOVAL_WRITE_GRACE,
            outgoing.send(error(
                ErrorCode::UnknownRoom,
                format!("no room with code {}", handle.code),
            )),
        )
        .await;
    }
}

async fn forward_input<I, E>(
    incoming: &mut I,
    handle: &RoomHandle,
    identity: &Identity,
    direct: ReplySender,
) where
    I: Stream<Item = Result<Incoming, E>> + Unpin,
{
    while let Some(Ok(frame)) = incoming.next().await {
        if direct.is_overflowed() {
            return;
        }
        match frame {
            Incoming::Intent(intent) if identity.conflicts(&intent) => {
                direct.send(error(ErrorCode::Forbidden, "join identity cannot change"));
            }
            Incoming::Intent(intent) => {
                if handle
                    .dispatch(Command {
                        intent,
                        role: identity.acknowledged.role,
                        name: identity.acknowledged.name.clone(),
                        replies: direct.clone(),
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Incoming::MalformedText => {
                direct.send(error(ErrorCode::BadRequest, "could not parse message"));
            }
            Incoming::NonText => {}
        }
        if direct.is_overflowed() {
            return;
        }
    }
}

async fn deliver<O>(
    mut direct: ReplyReceiver,
    mut events: broadcast::Receiver<ServerMsg>,
    outgoing: &mut O,
) where
    O: Sink<ServerMsg> + Unpin,
{
    // Joined has been sent; the rest of its snapshot prefix is still pending.
    let mut snapshot = true;
    let mut selected_broadcast = None;
    loop {
        if direct.is_overflowed() {
            return;
        }
        let reply = match direct.try_recv() {
            Ok(reply) => Some(reply),
            Err(TryRecvError::Disconnected) => return,
            Err(TryRecvError::Empty) if snapshot => direct.recv().await,
            Err(TryRecvError::Empty) => {
                if let Some(message) = selected_broadcast.take() {
                    // Rechecked direct readiness on this iteration, immediately
                    // before beginning the selected broadcast's write.
                    if direct.is_overflowed() || outgoing.send(message).await.is_err() {
                        return;
                    }
                    continue;
                }
                tokio::select! {
                    biased;
                    reply = direct.recv() => reply,
                    event = events.recv() => {
                        match event {
                            Ok(message) => selected_broadcast = Some(message),
                            Err(broadcast::error::RecvError::Lagged(_)) => {},
                            Err(broadcast::error::RecvError::Closed) => return,
                        }
                        // A broadcast can become ready after the direct branch
                        // was polled. Loop to check direct readiness again.
                        continue;
                    }
                }
            }
        };
        let Some(reply) = reply else { return };
        let message = match reply {
            Reply::JoinAccepted(accepted) => {
                let (joined, subscription) = accepted.into_joined();
                events = subscription;
                selected_broadcast = None;
                snapshot = true;
                joined
            }
            Reply::SnapshotEnd(message) => {
                snapshot = false;
                message
            }
            Reply::Ordinary(message) | Reply::JoinRejected(message) => message,
        };
        if direct.is_overflowed() || outgoing.send(message).await.is_err() {
            return;
        }
    }
}

fn error(code: ErrorCode, message: impl Into<String>) -> ServerMsg {
    ServerMsg::Error {
        code,
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{sink, stream};
    use tokio::sync::{mpsc, oneshot};

    #[tokio::test]
    async fn actor_termination_cancels_a_blocked_write_and_releases_the_guard() {
        let registry = Registry::new();
        let room = registry
            .create_room(crate::client_address::ClientAddress::NO_PEER, vec![], None)
            .await
            .unwrap();
        let actor = registry.get(&room.code).await.unwrap().actor;
        let incoming = stream::once(async {
            Ok::<_, ()>(Incoming::Intent(ClientMsg::JoinRoom {
                code: room.code.clone(),
                role: Role::Display,
                name: None,
                token: None,
            }))
        })
        .chain(stream::pending());
        let (writing, mut writes) = mpsc::channel(1);
        let (release, allowed) = oneshot::channel::<()>();
        let outgoing = sink::unfold((writing, allowed), |(writing, allowed), message| async {
            writing.send(message).await.map_err(|_| ())?;
            allowed.await.map_err(|_| ())?;
            Ok::<_, ()>((writing, oneshot::channel().1))
        });
        let attempt = run(Arc::clone(&registry), incoming, outgoing);
        tokio::pin!(attempt);
        tokio::select! {
            biased;
            _ = &mut attempt => panic!("runner ended before its first write"),
            message = writes.recv() => assert!(matches!(message, Some(ServerMsg::Joined { .. }))),
        }
        actor.abort();
        tokio::time::timeout(std::time::Duration::from_secs(2), &mut attempt)
            .await
            .expect("actor closure did not cancel write");
        drop(release);
        // The input and output adapters have been dropped despite blocked I/O.
        tokio::time::sleep(
            crate::registry::IDLE_WITHOUT_SOCKET + std::time::Duration::from_millis(100),
        )
        .await;
        assert!(registry.get(&room.code).await.is_none());
    }
}
