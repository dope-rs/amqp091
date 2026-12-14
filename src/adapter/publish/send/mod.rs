use std::{mem, pin::Pin, task};

use dope_fiber::task::{Fiber, context::PollCall};

use crate::adapter::channel::Lease;
use crate::adapter::conn::{Ready, Scope};
use crate::adapter::publish::Request;
use crate::failure;
use crate::service::{Domain, cancel::Ticket};
use crate::state::channel::cancel::lanes;

mod admit;
pub(super) mod mode;
mod phase;

pub(super) use phase::Phase;

type Tickets<'o, 'd, const ID: u8, T> = (Ticket<'o, 'd, lanes::Publish, ID>, T);

#[pin_project::pin_project(PinnedDrop)]
#[must_use = "a publish send must be polled to completion"]
pub struct Send<
    'exchange,
    'key,
    'properties,
    'body,
    'o,
    'r: 'o,
    'c: 'r,
    'b: 'c,
    'd: 'b,
    const ID: u8,
    A: Scope<'d, ID> = Ready<'d, ID>,
> {
    phase: Phase<'exchange, 'key, 'properties, 'body, 'o, 'r, 'c, 'b, 'd, ID, (), A>,
}

impl<'exchange, 'key, 'properties, 'body, 'o, 'r, 'c, 'b, 'd, const ID: u8, A: Scope<'d, ID>>
    Send<'exchange, 'key, 'properties, 'body, 'o, 'r, 'c, 'b, 'd, ID, A>
{
    pub(super) fn new(
        core: &'o Domain<'r, 'c, 'b, 'd, ID>,
        scope: A,
        lease: Lease<'c, 'd, ID>,
        draft: Request<'exchange, 'key, 'properties, 'body>,
    ) -> Self {
        Self {
            phase: Phase::new(core, scope, lease, draft),
        }
    }
}

impl<'c, 'b, 'd, const ID: u8, A: Scope<'d, ID>> Fiber<'d>
    for Send<'_, '_, '_, '_, '_, '_, 'c, 'b, 'd, ID, A>
{
    type Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        this.project().phase.poll(context)
    }
}

#[pin_project::pinned_drop]
impl<'d, const ID: u8, A: Scope<'d, ID>> PinnedDrop
    for Send<'_, '_, '_, '_, '_, '_, '_, '_, 'd, ID, A>
{
    fn drop(self: Pin<&mut Self>) {
        self.project().phase.cancel();
    }
}

const _: () = {
    assert!(
        mem::size_of::<Send<'_, '_, '_, '_, '_, '_, '_, '_, '_, 0>>()
            == mem::size_of::<Phase<'_, '_, '_, '_, '_, '_, '_, '_, '_, 0, (), Ready<'_, 0>>>()
    );
    assert!(
        mem::align_of::<Send<'_, '_, '_, '_, '_, '_, '_, '_, '_, 0>>()
            == mem::align_of::<Phase<'_, '_, '_, '_, '_, '_, '_, '_, '_, 0, (), Ready<'_, 0>>>()
    );
};
