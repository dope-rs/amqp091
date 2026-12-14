use std::{pin::Pin, task};

use dope_amqp091::adapter::conn;
use dope_amqp091::message::property::Properties;
use dope_amqp091::{adapter, failure};
use dope_fiber::task::{Fiber, Task, context::PollCall};
use dope_test::alloc::Tracker;

use crate::common::amqp::app::Endpoint;

pub struct Blocked<'properties, 'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b> {
    pub(crate) adapter: adapter::Adapter<'o, 'r, 'c, 'b, 'd, 0>,
    pub(crate) target: conn::Ready<'d, 0>,
    pub(crate) properties: &'properties Properties,
}

type Attempt<E> = Result<task::Poll<Result<(), E>>, E>;

impl<'c, 'b, 'd> Fiber<'d> for Blocked<'_, '_, '_, 'c, 'b, 'd> {
    type Output = Attempt<failure::Runtime<'c, 'b, 'd, 0>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, mut admit) = call.into_admit();
        let this = this.get_mut();
        let lease = {
            let context = admit.context();
            let token = context.region_token();
            if !this.adapter.connection().observe().read(token).is_blocked() {
                context.wake();
                return task::Poll::Pending;
            }
            this.adapter
                .channels()
                .reserve(token, this.target, 1)?
                .commit()
        };
        let result = Tracker::no_alloc(|| {
            let mut send = Task::new(this.adapter.publish().send(
                this.target,
                lease,
                Endpoint::request("", "blocked", this.properties, b"payload"),
            ));
            admit.poll(Pin::new(&mut send)).0
        });
        task::Poll::Ready(Ok(result))
    }
}
