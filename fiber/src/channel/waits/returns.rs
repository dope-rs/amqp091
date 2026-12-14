use dope_amqp091::adapter::Handle;
use std::task;

use dope::core::driver::schedule::ready::wake::{fanout, table};
use dope_amqp091::adapter::channel;
use dope_amqp091::failure;
use dope_fiber::task::{Fiber, context::PollCall};

pub(crate) struct NextReturn<
    'app,
    'o: 'app,
    'r: 'o,
    'c: 'r,
    'b: 'c,
    'd: 'b,
    B: ?Sized,
    const ID: u8,
> {
    handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>,
    lease: channel::Lease<'c, 'd, ID>,
    state: fanout::Registration<'o, 'd>,
    wait: Option<table::Registration<'o, 'd>>,
}

impl<'o, 'r, 'c, 'b, 'app, 'd, B: ?Sized, const ID: u8>
    NextReturn<'app, 'o, 'r, 'c, 'b, 'd, B, ID>
{
    pub(in crate::channel) fn new(
        handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>,
        lease: channel::Lease<'c, 'd, ID>,
    ) -> Self {
        Self {
            handle,
            lease,
            state: fanout::Registration::new(),
            wait: None,
        }
    }
}

impl<'c, 'b, 'd, B: ?Sized, const ID: u8> Fiber<'d> for NextReturn<'_, '_, '_, 'c, 'b, 'd, B, ID> {
    type Output = Result<Option<channel::Returned<'c, 'b, 'd>>, failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (fiber, cx) = call.into_parts();
        let this = fiber.get_mut();
        let conn = this.handle.adapter();
        let wake = cx.completion();
        let token = cx.region_token();
        let target = match task::ready!(conn.connection().observe().poll_ready(
            token,
            &mut this.state,
            wake,
        )) {
            Ok(target) => target,
            Err(error) => {
                this.wait = None;
                return task::Poll::Ready(Err(error));
            }
        };
        match conn
            .channels()
            .next_return(token, target, this.lease, &mut this.wait, wake)
        {
            Ok(None) => task::Poll::Pending,
            output => task::Poll::Ready(output),
        }
    }
}
