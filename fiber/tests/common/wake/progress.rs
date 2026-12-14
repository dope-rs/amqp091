use std::{mem, task};

use dope::core::driver::schedule::ready::wake::fanout;
use dope_amqp091::adapter::{channel, conn};
use dope_amqp091::failure;
use dope_fiber::task::{Fiber, context::PollCall};

pub enum Phase {
    Wait,
    Retire,
    Done,
}

pub struct Progress<'o, 'r, 'c, 'b, 'd> {
    pub(crate) channels: channel::Channels<'o, 'r, 'c, 'b, 'd, 0>,
    pub(crate) connection: conn::Connection<'o, 'r, 'c, 'b, 'd, 0>,
    pub(crate) target: conn::Epoch<'d, 0>,
    pub(crate) wait: fanout::Registration<'o, 'd>,
    pub(crate) phase: Phase,
}

impl<'d> Fiber<'d> for Progress<'_, '_, '_, '_, 'd> {
    type Output = Result<(), failure::Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        if matches!(this.phase, Phase::Done) {
            return task::Poll::Ready(Ok(()));
        }
        let wake = cx.completion();
        this.channels.watch_flow(&mut this.wait, &wake)?;
        if matches!(this.phase, Phase::Retire) {
            let local = cx.region_token();
            this.connection.control().retire(local, this.target);
        }
        this.phase = Phase::Done;
        task::Poll::Pending
    }
}

pub struct Event<'o, 'r, 'c, 'b, 'd> {
    pub connection: conn::Connection<'o, 'r, 'c, 'b, 'd, 0>,
    pub target: conn::Ready<'d, 0>,
    pub wait: fanout::Registration<'o, 'd>,
    pub retire: bool,
}

impl<'c, 'b, 'd> Fiber<'d> for Event<'_, '_, 'c, 'b, 'd> {
    type Output = Result<(), failure::Runtime<'c, 'b, 'd, 0>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let wake = cx.completion();
        let access = cx.region_token();
        let result = this.connection.observe().poll_retired(
            access,
            this.target.epoch(),
            &mut this.wait,
            wake,
        );
        if mem::take(&mut this.retire) {
            assert!(result.is_pending(), "last waiter must be registered");
            let mut start = this.connection.control().start(this.target, 200, "bad\0");
            let mut close = this.connection.control().close(this.target, 200, "bad\0");
            let token = cx.region_token();
            for result in [start.poll(token, wake), close.poll(token, wake)] {
                assert!(
                    matches!(
                        &result,
                        task::Poll::Ready(Err(error))
                            if matches!(
                                error.error(),
                                failure::Error::Protocol(failure::wire::Fault::TextNul {
                                    kind: failure::wire::Encoding::Short,
                                    offset: 3,
                                })
                            )
                    ),
                    "invalid close must fail with TextNul"
                );
            }
            let access = cx.region_token();
            assert!(
                matches!(
                    this.connection
                        .control()
                        .start(this.target, 200, "done")
                        .poll(access, wake),
                    task::Poll::Ready(Ok(()))
                ),
                "start connection close"
            );
        }
        result
    }
}
