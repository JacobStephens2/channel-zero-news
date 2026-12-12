//! The actor publishes one direct result here. Each queued item represents one
//! wire message and carries any metadata needed to deliver the snapshot.

use tokio::sync::broadcast;

use crate::direct::{self, DirectReceiver, DirectSender};
use crate::protocol::{Role, ServerMsg};
use crate::room_game::{AcceptedJoin, DirectReply, RejectedJoin};

pub(crate) type ReplyReceiver = DirectReceiver<Reply>;

pub(crate) fn channel() -> (ReplySender, ReplyReceiver) {
    let (sender, receiver) = direct::channel();
    (ReplySender(sender), receiver)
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
            DirectReply::JoinRejected(RejectedJoin { code, message }) => {
                self.0
                    .send(Reply::JoinRejected(super::error(code, message)));
            }
            DirectReply::JoinAccepted(accepted) => {
                let AcceptedJoin {
                    role,
                    name,
                    snapshot: [state, progress],
                    final_event,
                } = *accepted;
                self.0.send(Reply::JoinAccepted(JoinAcceptance {
                    role,
                    name,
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

pub(crate) enum Reply {
    Ordinary(ServerMsg),
    JoinRejected(ServerMsg),
    JoinAccepted(JoinAcceptance),
    SnapshotEnd(ServerMsg),
}

pub(crate) struct JoinAcceptance {
    pub(super) role: Role,
    pub(super) name: Option<String>,
    subscription: broadcast::Receiver<ServerMsg>,
}

impl JoinAcceptance {
    pub(super) fn into_joined(self) -> (ServerMsg, broadcast::Receiver<ServerMsg>) {
        let joined = ServerMsg::Joined {
            role: self.role,
            name: self.name,
        };
        (joined, self.subscription)
    }
}
