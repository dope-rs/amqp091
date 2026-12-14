use crate::protocol::method::{basic, pulls, queue};
use crate::protocol::wire::frame;

pub(crate) mod class;
pub mod method;
pub(crate) mod replays;
pub(crate) mod topology;
pub mod wire;

/// Capacity of the largest control-lane frame, `Channel.Close`.
pub(crate) const CONTROL_FRAME_CAPACITY: usize =
    frame::OVERHEAD + 4 + 2 + 1 + u8::MAX as usize + 2 + 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Confirm,
    Transaction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Confirmation {
    Ack,
    Nack { requeue: bool },
}

pub enum Response<'c, 'b, 'd, Consumer> {
    Empty(method::Kind),
    FlowOk(bool),
    QueueDeclareOk(queue::DeclareOk<'b, 'd>),
    QueuePurgeOk(queue::PurgeOk),
    QueueDeleteOk(queue::DeleteOk),
    Get(Option<pulls::Message<'c, 'b, 'd>>),
    BasicConsumeOk(basic::ConsumeOk<'b, 'd>, Consumer),
    BasicConsumeReplayOk,
}

pub enum Registration<'b, 'd, Consumer> {
    Registered(basic::ConsumeOk<'b, 'd>, Consumer),
    Replayed,
}

impl<Consumer, R: method::Unit> From<R> for Response<'_, '_, '_, Consumer> {
    fn from(reply: R) -> Self {
        Self::Empty(reply.into_kind())
    }
}

impl<'b, 'd, Consumer> From<queue::DeclareOk<'b, 'd>> for Response<'_, 'b, 'd, Consumer> {
    fn from(reply: queue::DeclareOk<'b, 'd>) -> Self {
        Self::QueueDeclareOk(reply)
    }
}

impl<Consumer> From<queue::PurgeOk> for Response<'_, '_, '_, Consumer> {
    fn from(reply: queue::PurgeOk) -> Self {
        Self::QueuePurgeOk(reply)
    }
}

impl<Consumer> From<queue::DeleteOk> for Response<'_, '_, '_, Consumer> {
    fn from(reply: queue::DeleteOk) -> Self {
        Self::QueueDeleteOk(reply)
    }
}

impl<'b, 'd, Consumer> From<Registration<'b, 'd, Consumer>> for Response<'_, 'b, 'd, Consumer> {
    fn from(done: Registration<'b, 'd, Consumer>) -> Self {
        match done {
            Registration::Registered(reply, key) => Self::BasicConsumeOk(reply, key),
            Registration::Replayed => Self::BasicConsumeReplayOk,
        }
    }
}

impl<Consumer> Response<'_, '_, '_, Consumer> {
    pub(crate) const fn kind(&self) -> method::Kind {
        match self {
            Self::Empty(kind) => *kind,
            Self::FlowOk(_) => method::Kind::FlowOk,
            Self::QueueDeclareOk(_) => method::Kind::QueueDeclare,
            Self::QueuePurgeOk(_) => method::Kind::QueuePurge,
            Self::QueueDeleteOk(_) => method::Kind::QueueDelete,
            Self::Get(_) => method::Kind::Get,
            Self::BasicConsumeOk(_, _) | Self::BasicConsumeReplayOk => method::Kind::Consume,
        }
    }
}

#[derive(Default, Clone, Copy)]
pub struct Negotiated {
    pub channel_max: u16,
    pub frame_max: u32,
    pub heartbeat: u16,
}
