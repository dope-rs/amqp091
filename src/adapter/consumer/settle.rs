use std::{
    cell::Cell,
    mem::MaybeUninit,
    num,
    task::{Poll, ready},
};

use dope::core::driver::schedule::ready::wake::{self, fanout, queue};
use dope::manifold::client::port::{Slot, error::Write};
use dope::net::link::egress::Rejection;
use dope_fiber::task::{Fiber, context::PollCall};
use o3::base::cell::region;
use o3::depot::queue::resident::fifo;

use crate::adapter::Gate;
use crate::adapter::consumer::{Error, Origin, Queued, Written};
use crate::failure::{self, wire::Capacity};
use crate::message::ack::Disposition;
use crate::protocol::method::{Encode, basic};
use crate::service::EpochAccess;

/// One disposition bound to the exact connection epoch and channel that
/// delivered its tag.
pub struct Settle<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    source: Origin<'o, 'r, 'c, 'b, 'd, ID>,
    delivery_tag: num::NonZero<u64>,
    credit: queue::Registration<'o, 'd, fifo::Scope<'c>>,
    state: Option<Disposition>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Settle<'o, 'r, 'c, 'b, 'd, ID> {
    pub(super) const fn new(
        source: Origin<'o, 'r, 'c, 'b, 'd, ID>,
        tag: num::NonZero<u64>,
        kind: Disposition,
    ) -> Self {
        Self {
            source,
            delivery_tag: tag,
            credit: queue::Registration::new(),
            state: Some(kind),
        }
    }

    pub fn written(self) -> impl Fiber<'d, Output = Result<Written, Error<'c, 'b, 'd, ID>>> {
        dope_fiber::fiber!('d => async move { self.await?.written().await })
    }

    pub fn poll(
        &mut self,
        access: &mut region::Token<region::Identity<'d>>,
        wake: wake::Address<'d>,
    ) -> Poll<Result<Queued<'o, 'r, 'c, 'b, 'd, ID>, Error<'c, 'b, 'd, ID>>> {
        let Some(kind) = self.state else {
            return Poll::Ready(Err(Error::Failed(failure::Error::Polled.into())));
        };
        let result = ready!(self.submit(kind, access, wake));
        self.state = None;
        if result.is_err() {
            self.source.0.core().admission().cancel(&mut self.credit);
        }
        Poll::Ready(result.map_err(Error::from_runtime))
    }

    fn submit(
        &mut self,
        kind: Disposition,
        access: &mut region::Token<region::Identity<'d>>,
        wake: wake::Address<'d>,
    ) -> Poll<Result<Queued<'o, 'r, 'c, 'b, 'd, ID>, failure::Runtime<'c, 'b, 'd, ID>>> {
        let source = self.source.0;
        let core = source.core();
        let gate = Gate::new(core, source.ready);
        let target = gate.epoch().raw();
        let lease = source.lease();
        let tag = self.delivery_tag;
        let credit = &mut self.credit;
        let closed = 'credit: {
            let Some(mut output) = core.acquire() else {
                break 'credit false;
            };
            match kind {
                Disposition::Ack => basic::Ack {
                    delivery_tag: tag.get(),
                    multiple: false,
                }
                .write(&mut output, lease.id()),
                Disposition::Nack { requeue } => basic::Nack {
                    delivery_tag: tag.get(),
                    multiple: false,
                    requeue,
                }
                .write(&mut output, lease.id()),
                Disposition::Reject { requeue } => basic::Reject {
                    delivery_tag: tag,
                    requeue,
                }
                .write(&mut output, lease.id()),
            }
            let Some(pair) = core.coordination.receipts.take() else {
                drop(output);
                core.sync();
                return Poll::Ready(Err(failure::Error::Capacity(Capacity::Settlement).into()));
            };
            let (receipt, peer) = pair.commit(Cell::new(false));
            let frame = core.encode(output, Some(peer))?;
            let mut storage = MaybeUninit::uninit();
            let mut slot =
                match core.reserve(access, target, frame, Some(lease.raw()), &mut storage) {
                    Ok(slot) => slot,
                    Err(Write::Rejected(Rejection::Capacity { .. })) => break 'credit false,
                    Err(Write::Unknown | Write::Inactive) => break 'credit true,
                    Err(Write::Rejected(cause)) => {
                        return Poll::Ready(Err(failure::Error::Egress(cause).into()));
                    }
                };
            let (frame, token) = slot.get_mut().parts();
            let state = token.borrow_mut(&core.session);
            let view = match state.try_content(target, lease.raw(), frame.as_ref().len()) {
                Ok(view) if !view.channel.is_retiring() => view,
                result => {
                    let error = result.err().unwrap_or(failure::Error::Closed);
                    drop(slot);
                    core.sync();
                    return Poll::Ready(Err(gate.error(access, error.into())));
                }
            };
            let lane = view.lane;
            let publish = view.channel.publish();
            if publish.publishing.is_active() || publish.is_waiting() {
                drop(slot);
                core.sync();
                core.admission().wait_channel(lane, credit, &wake)?;
                return Poll::Pending;
            }
            Slot::publish(slot);
            credit.clear();
            core.admission().wake_channel(lane);
            return Poll::Ready(Ok(Queued {
                source,
                kind,
                receipt,
            }));
        };
        if closed {
            return Poll::Ready(Err(gate.error(access, failure::Error::Closed)));
        }
        live(source, access)?;
        core.admission().wait_credit(credit, &wake)?;
        Poll::Pending
    }
}

fn live<'c, 'b, 'd, const ID: u8>(
    source: super::Receipt<'_, '_, 'c, 'b, 'd, ID>,
    access: &mut region::Token<region::Identity<'d>>,
) -> Result<(), failure::Runtime<'c, 'b, 'd, ID>> {
    match Gate::new(source.core(), source.ready).with(access) {
        EpochAccess::Live(state) => state
            .routes
            .project(source.lease().raw())
            .filter(|view| !view.channel.is_retiring())
            .map(|_view| ())
            .ok_or_else(|| failure::Error::Closed.into()),
        EpochAccess::Terminal(cause) => Err(cause.branded()),
        EpochAccess::Unknown => Err(failure::Error::Closed.into()),
    }
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Fiber<'d> for Settle<'o, 'r, 'c, 'b, 'd, ID> {
    type Output = Result<Queued<'o, 'r, 'c, 'b, 'd, ID>, Error<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let wake = context.completion();
        Self::poll(this.get_mut(), context.region_token(), wake)
    }
}

impl<const ID: u8> Drop for Settle<'_, '_, '_, '_, '_, ID> {
    fn drop(&mut self) {
        if self.credit.is_active() {
            self.source.0.core().admission().cancel(&mut self.credit);
        }
    }
}

pub(super) struct Wait<'o, 'd, Q> {
    pub(super) queued: Option<Q>,
    pub(super) wait: fanout::Registration<'o, 'd>,
}

impl<'o, 'c, 'b, 'd, const ID: u8> Fiber<'d> for Wait<'o, 'd, Queued<'o, '_, 'c, 'b, 'd, ID>> {
    type Output = Result<Written, Error<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let Some(Queued {
            source,
            kind,
            receipt,
        }) = this.queued.take()
        else {
            return Poll::Ready(Err(Error::Uncertain(failure::Error::Polled.into())));
        };
        live(source, context.region_token()).map_err(Error::Uncertain)?;
        if receipt.get() {
            return Poll::Ready(Err(Error::Uncertain(failure::Error::Closed.into())));
        }
        match receipt.try_unique() {
            Ok(_) => Poll::Ready(Ok(Written(kind))),
            Err(receipt) => {
                source
                    .core()
                    .coordination
                    .waiters()
                    .watch_flow(&mut this.wait, &context.completion())
                    .map_err(|error| Error::Uncertain(error.into()))?;
                this.queued = Some(Queued {
                    source,
                    kind,
                    receipt,
                });
                Poll::Pending
            }
        }
    }
}

const _: () = {
    assert!(size_of::<Option<Disposition>>() == size_of::<Disposition>());
    assert!(
        size_of::<Settle<'static, 'static, 'static, 'static, 'static, 0>>()
            == size_of::<[usize; 8]>()
    );
};
