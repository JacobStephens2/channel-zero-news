//! Publish direct results and order each connection's snapshots and broadcasts.
//! Each queued item represents one wire message, including snapshot markers.

use std::future::Future;

use tokio::sync::{broadcast, mpsc::error::TryRecvError};

use crate::direct::{self, DirectReceiver, DirectSender};
use crate::protocol::ServerMsg;
use crate::room_game::{AcceptedJoin, AcknowledgedIdentity, DirectReply};

pub(crate) struct Pending(DirectReceiver<Reply>);

pub(crate) fn channel() -> (ReplySender, Pending) {
    let (sender, receiver) = direct::channel();
    (ReplySender(sender), Pending(receiver))
}

#[derive(Clone)]
pub(crate) struct ReplySender(DirectSender<Reply>);

impl ReplySender {
    /// Queue the complete direct result without waiting. The actor calls this
    /// after publishing activity and broadcasts, before processing another intent.
    pub(crate) fn publish(&self, direct: DirectReply, events: &broadcast::Sender<ServerMsg>) {
        match direct {
            DirectReply::Ordinary(messages) => {
                for message in messages {
                    self.send(message);
                }
            }
            DirectReply::JoinRejected(rejection) => {
                self.0.send(Reply::JoinRejected(rejection.into()));
            }
            DirectReply::JoinAccepted(accepted) => {
                let AcceptedJoin {
                    identity,
                    snapshot: [state, progress],
                    final_event,
                } = *accepted;
                self.0.send(Reply::JoinAccepted(JoinAcceptance {
                    identity,
                    subscription: events.subscribe(),
                }));
                self.send(state);
                let last = match final_event {
                    Some(event) => {
                        self.send(progress);
                        event
                    }
                    None => progress,
                };
                self.0.send(Reply::SnapshotEnd(last));
            }
        }
    }

    pub(super) fn send(&self, message: ServerMsg) {
        self.0.send(Reply::Ordinary(message));
    }

    pub(super) fn is_overflowed(&self) -> bool {
        self.0.is_overflowed()
    }
}

enum Reply {
    Ordinary(ServerMsg),
    JoinRejected(ServerMsg),
    JoinAccepted(JoinAcceptance),
    SnapshotEnd(ServerMsg),
}

struct JoinAcceptance {
    identity: AcknowledgedIdentity,
    subscription: broadcast::Receiver<ServerMsg>,
}

impl JoinAcceptance {
    fn begin_snapshot(self) -> (ServerMsg, Subscription) {
        let joined = ServerMsg::Joined {
            role: self.identity.role,
            name: self.identity.name,
        };
        let subscription = Subscription {
            events: self.subscription,
            in_snapshot: true,
            selected: None,
        };
        (joined, subscription)
    }
}

pub(super) enum Admission {
    Rejected(ServerMsg),
    Accepted {
        identity: AcknowledgedIdentity,
        joined: ServerMsg,
        delivery: Delivery,
    },
}

impl Pending {
    pub(super) fn overflowed(&self) -> impl Future<Output = ()> + Send + 'static {
        self.0.overflowed()
    }

    pub(super) async fn admit(mut self) -> Option<Admission> {
        let first = self.0.recv().await?;
        if self.0.is_overflowed() {
            return None;
        }
        match first {
            Reply::JoinAccepted(accepted) => {
                let identity = accepted.identity.clone();
                let (joined, subscription) = accepted.begin_snapshot();
                Some(Admission::Accepted {
                    identity,
                    joined,
                    delivery: Delivery {
                        direct: self.0,
                        subscription,
                    },
                })
            }
            Reply::JoinRejected(message) => Some(Admission::Rejected(message)),
            Reply::Ordinary(_) | Reply::SnapshotEnd(_) => None,
        }
    }
}

pub(super) struct Delivery {
    direct: DirectReceiver<Reply>,
    subscription: Subscription,
}

struct Subscription {
    events: broadcast::Receiver<ServerMsg>,
    in_snapshot: bool,
    selected: Option<ServerMsg>,
}

impl Delivery {
    pub(super) async fn recv(&mut self) -> Option<ServerMsg> {
        let message = loop {
            if self.direct.is_overflowed() {
                return None;
            }
            let reply = match self.direct.try_recv() {
                Ok(reply) => reply,
                Err(TryRecvError::Disconnected) => return None,
                Err(TryRecvError::Empty) if self.subscription.selected.is_some() => {
                    break self.subscription.selected.take()?;
                }
                Err(TryRecvError::Empty) => tokio::select! {
                    biased;
                    reply = self.direct.recv() => reply?,
                    event = self.subscription.events.recv(), if !self.subscription.in_snapshot => {
                        match event {
                            Ok(message) => self.subscription.selected = Some(message),
                            Err(broadcast::error::RecvError::Lagged(_)) => {},
                            Err(broadcast::error::RecvError::Closed) => return None,
                        }
                        // A replay may have arrived after the direct branch
                        // was polled. Recheck before releasing this event.
                        continue;
                    }
                },
            };
            break self.apply(reply);
        };
        (!self.direct.is_overflowed()).then_some(message)
    }

    fn apply(&mut self, reply: Reply) -> ServerMsg {
        match reply {
            Reply::JoinAccepted(accepted) => {
                let (joined, subscription) = accepted.begin_snapshot();
                // Drop both the old receiver's backlog and its selected event.
                self.subscription = subscription;
                joined
            }
            Reply::SnapshotEnd(message) => {
                self.subscription.in_snapshot = false;
                message
            }
            Reply::Ordinary(message) | Reply::JoinRejected(message) => message,
        }
    }
}
