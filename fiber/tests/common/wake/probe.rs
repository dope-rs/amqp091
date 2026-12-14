use std::task;

use dope::core::driver::schedule::ready::wake::fanout;
use dope_amqp091::adapter::{channel, conn};
use dope_amqp091::failure;
use dope_fiber::task::{Fiber, context::PollCall};
use o3::depot::queue::resident::Refusal;

#[derive(Debug)]
pub enum Error {
    Owner(failure::Error),
    Reused,
    Contender(failure::Error),
    Held(failure::Error),
}

pub enum Phase {
    Owner,
    Contender,
    Done,
}

pub struct Probe<'o, 'r, 'c, 'b, 'd> {
    pub(crate) channels: channel::Channels<'o, 'r, 'c, 'b, 'd, 0>,
    pub(crate) connection: conn::Connection<'o, 'r, 'c, 'b, 'd, 0>,
    pub(crate) target: conn::Epoch<'d, 0>,
    pub(crate) owner: fanout::Registration<'o, 'd>,
    pub(crate) contender: fanout::Registration<'o, 'd>,
    pub(crate) phase: Phase,
}

impl<'d> Fiber<'d> for Probe<'_, '_, '_, '_, 'd> {
    type Output = Result<(), Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        match this.phase {
            Phase::Owner => {
                let wake = cx.completion();
                this.channels
                    .watch_flow(&mut this.owner, &wake)
                    .map_err(Error::Owner)?;
                this.phase = Phase::Contender;
                let local = cx.region_token();
                this.connection.control().retire(local, this.target);
                task::Poll::Pending
            }
            Phase::Contender => {
                let wake = cx.completion();
                match this.channels.watch_flow(&mut this.contender, &wake) {
                    Ok(()) => return task::Poll::Ready(Err(Error::Reused)),
                    Err(failure::Error::Fanout(Refusal::Full)) => {}
                    Err(error) => return task::Poll::Ready(Err(Error::Contender(error))),
                }
                this.owner.clear();
                this.channels
                    .watch_flow(&mut this.contender, &wake)
                    .map_err(Error::Held)?;
                this.phase = Phase::Done;
                let local = cx.region_token();
                this.connection.control().retire(local, this.target);
                task::Poll::Pending
            }
            Phase::Done => task::Poll::Ready(Ok(())),
        }
    }
}
