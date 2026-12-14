use std::task;

use dope_amqp091::adapter::method;
use dope_amqp091::failure;
use dope_amqp091::protocol::method::{Op, queue};
use dope_fiber::task::{Fiber, context::PollCall};
use dope_test::alloc::Tracker;

pub struct Purge<'a, 'name, 'o, 'r, 'c, 'b, 'd> {
    pub(crate) call: &'a mut method::Call<'o, 'r, 'c, 'b, 'd, 0, queue::Purge<'name>>,
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b> Fiber<'d> for Purge<'_, '_, 'o, 'r, 'c, 'b, 'd> {
    type Output = Result<queue::PurgeOk, failure::Runtime<'c, 'b, 'd, 0>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let wake = cx.completion();
        let local = cx.region_token();
        Tracker::no_alloc(|| Op::poll(this.call, local, wake))
    }
}
