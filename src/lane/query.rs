use crate::{
    lane::{limits, own},
    wire,
};
use dope::timer;
use dope_manifold::desk;
use std::num;

pub(crate) const DEPTH: usize = 64;
/// the longest body that `get` keeps
pub(super) const LONGEST: u32 = 16 << 20;
/// a message without its body: names of 255 bytes, one frame of properties, and the frame of the body
pub(crate) const HEADS: u32 = 66_333;

#[derive(Clone, Copy)]
pub struct Number {
    pub at: u16,
    pub life: u32,
}

#[derive(Clone, Copy)]
pub enum Settle {
    Ack(bool),
    Nack(bool),
    Reject(bool),
}

#[derive(Clone, Copy)]
pub enum Query {
    Login,
    Open(Number),
    Shut(Number),
    Call(Number, (u16, u16), Option<&'static str>),
    /// and whether it is `no_ack`
    Get(Number, bool),
    Send(Number, num::NonZeroU64, Settle),
    Publish(Number, bool),
    /// the space for its unread messages, and its `longest`
    Consume(Number, u32, u32),
    Close,
}

impl Query {
    pub(crate) const PUBLISH: &'static str = "basic.publish";
    pub(crate) const GET: &'static str = "basic.get";

    /// the channel it is for, unless it opens one
    pub(super) fn channel(self) -> Option<Number> {
        match self {
            Self::Login | Self::Open(_) | Self::Close => None,
            Self::Shut(n)
            | Self::Call(n, ..)
            | Self::Get(n, ..)
            | Self::Send(n, ..)
            | Self::Publish(n, _)
            | Self::Consume(n, ..) => Some(n),
        }
    }

    pub(super) fn kept(self) -> Option<&'static str> {
        match self {
            Self::Call(.., name) => name,
            Self::Get(_, true) => Some(Self::GET),
            Self::Publish(..) => Some(Self::PUBLISH),
            _ => None,
        }
    }
}

pub struct Amqp;

impl desk::Pool for Amqp {
    type Query = Query;
    type Reply = Result<Option<limits::Limits>, crate::Error>;
    type Fault = crate::Fault;
    type Own = own::Own;
    type Pin = ();
    const DEPTH: usize = DEPTH;
    const ENDLESS: bool = false;
    const MOST: u32 = 4096;
    const UP: usize = wire::FRAME;
    const WARM: bool = false;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(200), timer::Span::ms(30000));

    fn most(query: &Query) -> u32 {
        match query {
            Query::Consume(_, space, _) => *space,
            Query::Get(..) => LONGEST + HEADS,
            Query::Send(..) => 0,
            _ => Self::MOST,
        }
    }
}
