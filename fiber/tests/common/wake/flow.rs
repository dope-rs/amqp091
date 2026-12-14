use std::task;

use dope_amqp091::adapter::{channel, conn};
use dope_amqp091::failure;
use dope_fiber::task::{Fiber, context::PollCall};

pub struct Flow<'o, 'r, 'c, 'b, 'd> {
    pub(crate) channels: channel::Channels<'o, 'r, 'c, 'b, 'd, 0>,
    pub(crate) target: conn::Ready<'d, 0>,
    pub(crate) lease: channel::Lease<'c, 'd, 0>,
    pub(crate) active: bool,
}

impl<'c, 'b, 'd> Fiber<'d> for Flow<'_, '_, 'c, 'b, 'd> {
    type Output = Result<(), failure::Runtime<'c, 'b, 'd, 0>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let access = cx.region_token();
        if this.channels.flow_active(access, this.target, this.lease)? == Some(this.active) {
            task::Poll::Ready(Ok(()))
        } else {
            cx.wake();
            task::Poll::Pending
        }
    }
}
