use std::cell::Cell;
use std::{pin::Pin, task};

use dope::core::driver::schedule::app::PollResult;
use dope::manifold::client::close;
use dope_amqp091::adapter::channel::Lease;
use dope_amqp091::adapter::{conn, method};
use dope_amqp091::protocol::method::{Op, channel, queue};
use dope_amqp091::protocol::wire::text::short;
use dope_amqp091::{adapter, failure};
use dope_fiber::task::{Fiber, Task, context::PollCall};

use crate::common::amqp::Tune;

pub const TUNE: Tune = Tune::new(16, 131_072, 0);
pub const PURGE: queue::Purge<'static> = queue::Purge {
    queue: short::Name::EMPTY,
};

pub enum Open<'o, 'r, 'c, 'b, 'd> {
    Reserve(adapter::Adapter<'o, 'r, 'c, 'b, 'd, 0>, conn::Ready<'d, 0>),
    Method(
        Lease<'c, 'd, 0>,
        method::Call<'o, 'r, 'c, 'b, 'd, 0, channel::Open>,
    ),
}

impl<'c, 'b, 'd> Fiber<'d> for Open<'_, '_, 'c, 'b, 'd> {
    type Output = Result<Lease<'c, 'd, 0>, failure::Runtime<'c, 'b, 'd, 0>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let wake = cx.completion();
        let token = cx.region_token();
        loop {
            match this {
                Self::Reserve(adapter, target) => {
                    let lease = adapter.channels().reserve(token, *target, 1)?.commit();
                    *this = Self::Method(lease, adapter.call(*target, lease, channel::Open));
                }
                Self::Method(lease, call) => {
                    return Op::poll(call, token, wake).map_ok(|()| *lease);
                }
            }
        }
    }
}

mod flow;
pub use flow::Flow;

#[pin_project::pin_project]
pub struct Publish<'g, S, F> {
    #[pin]
    pub(crate) send: Task<S>,
    pub(crate) head: Option<Pin<&'g mut Task<F>>>,
}

impl<'d, S: Fiber<'d>, F: Fiber<'d>> Fiber<'d> for Publish<'_, S, F> {
    type Output = S::Output;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, admit) = call.into_admit();
        let this = this.project();
        let (sent, cx) = admit.poll(this.send);
        if sent.is_pending()
            && let Some(head) = this.head.as_mut()
            && let PollResult::Polled(result) = cx.try_poll(head.as_mut())
        {
            assert!(result.is_pending(), "head request awaits peer disconnect");
            *this.head = None;
        }
        sent
    }
}

pub mod progress;

pub mod probe;

mod purge;
pub use purge::Purge;

pub struct Blocked<'o, 'r, 'c, 'b, 'd>(pub conn::Observe<'o, 'r, 'c, 'b, 'd, 0>);

impl<'d> Fiber<'d> for Blocked<'_, '_, '_, '_, 'd> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        if this.0.read(cx.region_token()).is_blocked() {
            task::Poll::Ready(())
        } else {
            cx.wake();
            task::Poll::Pending
        }
    }
}

pub struct Live<'o, 'r, 'c, 'b, 'd>(pub conn::Observe<'o, 'r, 'c, 'b, 'd, 0>);

impl<'d> Fiber<'d> for Live<'_, '_, '_, '_, 'd> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        if this.0.read(cx.region_token()).is_ready() {
            task::Poll::Ready(())
        } else {
            cx.wake();
            task::Poll::Pending
        }
    }
}

pub struct Failed<'o, 'r, 'c, 'b, 'd>(pub conn::Observe<'o, 'r, 'c, 'b, 'd, 0>);

impl<'d> Fiber<'d> for Failed<'_, '_, '_, '_, 'd> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        if this.0.read(cx.region_token()).is_failed() {
            task::Poll::Ready(())
        } else {
            cx.wake();
            task::Poll::Pending
        }
    }
}

pub struct Cycle<'o, 'r, 'c, 'b, 'd>(pub conn::Observe<'o, 'r, 'c, 'b, 'd, 0>);

impl<'d> Fiber<'d> for Cycle<'_, '_, '_, '_, 'd> {
    type Output = Option<u64>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        task::Poll::Ready(this.0.read(cx.region_token()).ready_cycle())
    }
}

pub struct ReplayFailed<'o, 'r, 'c, 'b, 'd>(pub conn::Observe<'o, 'r, 'c, 'b, 'd, 0>);

impl<'d> Fiber<'d> for ReplayFailed<'_, '_, '_, '_, 'd> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let view = this.0.read(cx.region_token());
        assert_eq!(view.generation(), 2);
        assert_eq!(view.ready_cycle(), None);
        task::Poll::Ready(())
    }
}

pub struct CancelExit<'o, 'r, 'c, 'b, 'd>(pub conn::Observe<'o, 'r, 'c, 'b, 'd, 0>);

impl<'d> Fiber<'d> for CancelExit<'_, '_, '_, '_, 'd> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let view = this.0.read(cx.region_token());
        assert_eq!(view.generation(), 2);
        assert!(matches!(
            view.last_exit(),
            Some(cause)
                if cause.generation() == 1
                    && matches!(cause.error(), failure::Error::Disconnected(
                        failure::Reason::Local(close::LocalOrigin::OperationCancelled)
                    ))
        ));
        task::Poll::Ready(())
    }
}

pub struct ProtocolExit<'o, 'r, 'c, 'b, 'd>(pub conn::Observe<'o, 'r, 'c, 'b, 'd, 0>);

impl<'d> Fiber<'d> for ProtocolExit<'_, '_, '_, '_, 'd> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let view = this.0.read(cx.region_token());
        assert_eq!(
            view.last_exit().map(failure::Exit::reason),
            Some(failure::Reason::Protocol)
        );
        task::Poll::Ready(())
    }
}

#[pin_project::pin_project]
pub struct Wait<'flag, F, const MASK: u8> {
    #[pin]
    fiber: Task<F>,
    flags: &'flag Cell<u8>,
}

impl<'flag, F, const MASK: u8> Wait<'flag, F, MASK> {
    pub fn new(fiber: F, flags: &'flag Cell<u8>) -> Self {
        Self {
            fiber: Task::new(fiber),
            flags,
        }
    }
}

impl<'d, F: Fiber<'d>, const MASK: u8> Fiber<'d> for Wait<'_, F, MASK> {
    type Output = F::Output;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, admit) = call.into_admit();
        let this = this.project();
        let (poll, _) = admit.poll(this.fiber);
        if poll.is_pending() {
            this.flags.set(this.flags.get() | MASK);
        }
        poll
    }
}

pub struct Timeout<'o, 'r, 'c, 'b, 'd>(pub conn::Observe<'o, 'r, 'c, 'b, 'd, 0>);

impl<'d> Fiber<'d> for Timeout<'_, '_, '_, '_, 'd> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<()> {
        let (this, cx) = call.into_parts();
        let view = this.get_mut().0.read(cx.region_token());
        assert_eq!(
            view.last_exit().map(failure::Exit::reason),
            Some(failure::Reason::InboundTimeout)
        );
        task::Poll::Ready(())
    }
}

pub struct ServerClose<'o, 'r, 'c, 'b, 'd>(pub conn::Observe<'o, 'r, 'c, 'b, 'd, 0>);

impl<'d> Fiber<'d> for ServerClose<'_, '_, '_, '_, 'd> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<()> {
        let (this, cx) = call.into_parts();
        let view = this.get_mut().0.read(cx.region_token());
        assert!(matches!(
            view.last_exit().map(failure::Exit::error),
            Some(failure::Error::Server {
                reply_code: 403,
                class_id: 0,
                method_id: 0,
                ..
            })
        ));
        task::Poll::Ready(())
    }
}

pub struct StillReady<'o, 'r, 'c, 'b, 'd> {
    pub observe: conn::Observe<'o, 'r, 'c, 'b, 'd, 0>,
    pub ready: conn::Ready<'d, 0>,
}

impl<'d> Fiber<'d> for StillReady<'_, '_, '_, '_, 'd> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<()> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let view = this.observe.read(cx.region_token());
        assert!(view.ready() == Some(this.ready));
        task::Poll::Ready(())
    }
}
