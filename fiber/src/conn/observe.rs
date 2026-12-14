use dope::core::driver::schedule::ready::wake::fanout;
use dope_amqp091::adapter::Handle;
use dope_amqp091::adapter::conn;
use dope_amqp091::failure;
use dope_fiber::task::{Fiber, context::PollCall};
use o3::base::cell::region;
use std::{marker::PhantomData, task};

use crate::conn::{Lease, Retired};

/// Read-only connection facet.
#[repr(transparent)]
pub struct Observe<'app, 'o: 'app, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, B: ?Sized, const ID: u8> {
    handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>,
}

impl<B: ?Sized, const ID: u8> Copy for Observe<'_, '_, '_, '_, '_, '_, B, ID> {}

impl<B: ?Sized, const ID: u8> Clone for Observe<'_, '_, '_, '_, '_, '_, B, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'o, 'r, 'c, 'b, 'app, 'd, B: ?Sized, const ID: u8> Observe<'app, 'o, 'r, 'c, 'b, 'd, B, ID> {
    pub(super) const fn new(handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>) -> Self {
        Self { handle }
    }

    pub fn epoch(
        self,
    ) -> impl Fiber<'d, Output = Result<conn::Epoch<'d, ID>, failure::Runtime<'c, 'b, 'd, ID>>>
    {
        Wait::<_, conn::Epoch<'d, ID>>::new(self.handle.adapter().connection().observe())
    }

    pub fn ready(
        self,
    ) -> impl Fiber<'d, Output = Result<conn::Ready<'d, ID>, failure::Runtime<'c, 'b, 'd, ID>>>
    {
        Wait::<_, conn::Ready<'d, ID>>::new(self.handle.adapter().connection().observe())
    }

    pub fn read<'state>(
        self,
        access: &'state region::Token<region::Identity<'d>>,
    ) -> conn::View<'state, 'r, 'c, 'b, 'd, ID>
    where
        'o: 'state,
    {
        self.handle.adapter().connection().observe().read(access)
    }

    /// Samples the exact topology-ready transport lifetime.
    pub fn lease(
        self,
        ready: conn::Ready<'d, ID>,
    ) -> impl Fiber<'d, Output = Result<Option<Lease<'d, ID>>, failure::Runtime<'c, 'b, 'd, ID>>>
    {
        Exact {
            observe: self.handle.adapter().connection().observe(),
            ready,
        }
    }

    pub fn unblocked(
        self,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> {
        Wait::<_, ()>::new(self.handle.adapter().connection().observe())
    }

    /// Waits until the exact transport generation is no longer active.
    pub fn retired(self, epoch: conn::Epoch<'d, ID>) -> Retired<'o, 'r, 'c, 'b, 'd, ID> {
        let state = self.handle.adapter().connection().observe();
        Retired::new(state, epoch)
    }
}

struct Wait<'o, 'd, O, T> {
    observe: O,
    wait: fanout::Registration<'o, 'd>,
    output: PhantomData<fn() -> T>,
}

impl<'o, 'd, O, T> Wait<'o, 'd, O, T> {
    fn new(observe: O) -> Self {
        Self {
            observe,
            wait: fanout::Registration::new(),
            output: PhantomData,
        }
    }
}

impl<'o, 'c, 'b, 'd, const ID: u8> Fiber<'d>
    for Wait<'o, 'd, conn::Observe<'o, '_, 'c, 'b, 'd, ID>, conn::Epoch<'d, ID>>
{
    type Output = Result<conn::Epoch<'d, ID>, failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let wake = context.completion();
        let access = context.region_token();
        this.observe.poll_epoch(access, &mut this.wait, wake)
    }
}

impl<'o, 'c, 'b, 'd, const ID: u8> Fiber<'d>
    for Wait<'o, 'd, conn::Observe<'o, '_, 'c, 'b, 'd, ID>, conn::Ready<'d, ID>>
{
    type Output = Result<conn::Ready<'d, ID>, failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let wake = context.completion();
        let access = context.region_token();
        this.observe.poll_ready(access, &mut this.wait, wake)
    }
}

impl<'o, 'c, 'b, 'd, const ID: u8> Fiber<'d>
    for Wait<'o, 'd, conn::Observe<'o, '_, 'c, 'b, 'd, ID>, ()>
{
    type Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let wake = context.completion();
        let access = context.region_token();
        this.observe.poll_unblock(access, &mut this.wait, wake)
    }
}

struct Exact<O, R> {
    observe: O,
    ready: R,
}

impl<'c, 'b, 'd, const ID: u8> Fiber<'d>
    for Exact<conn::Observe<'_, '_, 'c, 'b, 'd, ID>, conn::Ready<'d, ID>>
{
    type Output = Result<Option<Lease<'d, ID>>, failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let access = context.region_token();
        let view = this.observe.read_in(access, this.ready)?;
        let Some((epoch, end)) = view.deadline() else {
            return task::Poll::Ready(Ok(None));
        };
        task::Poll::Ready(Ok(Some(Lease {
            ready: this.ready,
            generation: epoch,
            expires_at: end,
        })))
    }
}

const _: () = assert!(
    std::mem::size_of::<Observe<'static, 'static, 'static, 'static, 'static, 'static, (), 0>>()
        == std::mem::size_of::<usize>()
);
