use crate::lane::{limits, query};
use dope_fiber::ask::{self, hold, part};
use std::{num, pin, task};

/// settles one delivery; dropped unsettled, the message goes back to its queue when the channel closes
#[must_use]
pub struct Acker<'c> {
    pub(super) conn: &'c crate::Connection,
    pub(super) number: query::Number,
    pub(super) tag: num::NonZeroU64,
}

impl Acker<'_> {
    pub fn ack(self) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        Sent::New(self, query::Settle::Ack(false))
    }

    /// acknowledges this delivery and all earlier ones of the channel
    pub fn through(self) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        Sent::New(self, query::Settle::Ack(true))
    }

    /// refuses it; without `requeue` it is dropped or dead-lettered
    pub fn nack(self, requeue: bool) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        Sent::New(self, query::Settle::Nack(requeue))
    }

    /// `nack` by `basic.reject`
    pub fn reject(self, requeue: bool) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        Sent::New(self, query::Settle::Reject(requeue))
    }
}

pub(super) struct Ack;

impl ask::Shape<query::Amqp> for Ack {
    type Up = ask::Bare;
    type View<'l> = ();
    type Owned = ();
    type Error = crate::Error;

    fn view(
        reply: Result<Option<limits::Limits>, crate::Error>,
        _: &[u8],
    ) -> Result<(), crate::Error> {
        reply?;
        Ok(())
    }

    fn to_owned((): ()) -> Result<(), crate::Error> {
        Ok(())
    }

    fn is_kept(&self) -> bool {
        false
    }
}

type Waiting<'c> = part::Values<ask::Asked<ask::Ask<query::Amqp, Ack, hold::On<'c>>>>;

enum Sent<'c> {
    New(Acker<'c>, query::Settle),
    Wait(&'c limits::Limits, Waiting<'c>),
}

impl dope_fiber::Op for Sent<'_> {
    type Output = Result<(), crate::Error>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let sent = self.get_mut();
        loop {
            match sent {
                Self::New(a, how) => {
                    use crate::lane::query::Query;
                    let limits = &a.conn.limits;
                    let batch = &limits.batch;
                    let waiting = batch.waiting.get();
                    if waiting == 0 && batch.awake.get() == Some(a.number.life) {
                        let mut queue = batch.queue.borrow_mut();
                        if queue.len() < queue.capacity() {
                            use crate::lane::limits::Word;
                            queue.push_back(Word::Settle(a.number.at, a.tag, *how));
                            return task::Poll::Ready(Ok(()));
                        }
                    }
                    let ask = Query::Send(a.number, a.tag, *how);
                    batch.waiting.set(waiting + 1);
                    *sent = Self::Wait(limits, a.conn.hold.ask(ask, Ack).into_owned());
                }
                Self::Wait(limits, ask) => {
                    return pin::Pin::new(ask).poll(turn).map_err(|e| limits.settle(e));
                }
            }
        }
    }
}

impl Drop for Sent<'_> {
    fn drop(&mut self) {
        if let Self::Wait(limits, _) = self {
            let waiting = &limits.batch.waiting;
            waiting.set(waiting.get() - 1);
        }
    }
}
