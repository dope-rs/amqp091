use std::{mem, pin::Pin, task};

use dope_fiber::task::{Fiber, context::PollCall};

use crate::adapter::{channel, conn};
use crate::failure;
use crate::protocol::method;
use crate::service;

mod sealed;

#[pin_project::pin_project(PinnedDrop)]
#[must_use = "a method call must be polled or dropped"]
pub struct Call<
    'o,
    'r: 'o,
    'c: 'r,
    'b: 'c,
    'd: 'b,
    const ID: u8,
    M,
    A: conn::Scope<'d, ID> = conn::Ready<'d, ID>,
> {
    stage: sealed::Stage<'o, 'r, 'c, 'b, 'd, ID, M, A>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8, M, A: conn::Scope<'d, ID>>
    Call<'o, 'r, 'c, 'b, 'd, ID, M, A>
{
    pub(in crate::adapter) fn new(
        core: &'o service::Domain<'r, 'c, 'b, 'd, ID>,
        scope: A,
        lease: channel::Lease<'c, 'd, ID>,
        method: M,
    ) -> Self {
        Self {
            stage: sealed::Stage::Start {
                core,
                scope,
                wait: A::Wait::default(),
                lease,
                method,
            },
        }
    }
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8, M: method::Op<'d, ID>, A: conn::Scope<'d, ID>> Fiber<'d>
    for Call<'o, 'r, 'c, 'b, 'd, ID, M, A>
{
    type Output = Result<M::Output<'o, 'r, 'c, 'b, ID>, failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let wake = context.completion();
        let access = context.region_token();
        M::poll(this.get_mut(), access, wake)
    }
}

#[pin_project::pinned_drop]
impl<'o, 'r, 'c, 'b, 'd, const ID: u8, M, A: conn::Scope<'d, ID>> PinnedDrop
    for Call<'o, 'r, 'c, 'b, 'd, ID, M, A>
{
    fn drop(self: Pin<&mut Self>) {
        self.get_mut().stage.cancel();
    }
}

const _: () = assert!(
    mem::size_of::<Call<'static, 'static, 'static, 'static, 'static, 0, method::channel::Open>>()
        == 10 * mem::size_of::<usize>()
);
