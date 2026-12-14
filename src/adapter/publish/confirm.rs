use std::{mem, pin::Pin, task};

use dope_fiber::task::{Fiber, context::PollCall};

use crate::adapter::channel::Lease;
use crate::adapter::conn::{Ready, Scope};
use crate::adapter::publish::{Request, send::Phase};
use crate::failure;
use crate::protocol::Confirmation;
use crate::service::Domain;

#[pin_project::pin_project(PinnedDrop)]
#[must_use = "a confirmed publish must be polled to completion"]
pub struct Confirm<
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
    phase: Phase<'exchange, 'key, 'properties, 'body, 'o, 'r, 'c, 'b, 'd, ID, Confirmation, A>,
}

impl<'exchange, 'key, 'properties, 'body, 'o, 'r, 'c, 'b, 'd, const ID: u8, A: Scope<'d, ID>>
    Confirm<'exchange, 'key, 'properties, 'body, 'o, 'r, 'c, 'b, 'd, ID, A>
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
    for Confirm<'_, '_, '_, '_, '_, '_, 'c, 'b, 'd, ID, A>
{
    type Output = Result<Confirmation, failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        this.project().phase.poll(context)
    }
}

#[pin_project::pinned_drop]
impl<'d, const ID: u8, A: Scope<'d, ID>> PinnedDrop
    for Confirm<'_, '_, '_, '_, '_, '_, '_, '_, 'd, ID, A>
{
    fn drop(self: Pin<&mut Self>) {
        self.project().phase.cancel();
    }
}

const _: () = {
    assert!(
        mem::size_of::<Confirm<'_, '_, '_, '_, '_, '_, '_, '_, '_, 0>>()
            == mem::size_of::<
                Phase<'_, '_, '_, '_, '_, '_, '_, '_, '_, 0, Confirmation, Ready<'_, 0>>,
            >()
    );
    assert!(
        mem::align_of::<Confirm<'_, '_, '_, '_, '_, '_, '_, '_, '_, 0>>()
            == mem::align_of::<
                Phase<'_, '_, '_, '_, '_, '_, '_, '_, '_, 0, Confirmation, Ready<'_, 0>>,
            >()
    );
};
