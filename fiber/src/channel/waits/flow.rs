use dope_amqp091::adapter::Handle;
use std::task;

use dope::core::driver::schedule::ready::wake::fanout;
use dope_amqp091::adapter::channel;
use dope_amqp091::failure;
use dope_fiber::task::{Fiber, context::PollCall};

pub(crate) struct Flow<'app, 'o: 'app, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, B: ?Sized, const ID: u8> {
    handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>,
    lease: channel::Lease<'c, 'd, ID>,
    state: fanout::Registration<'o, 'd>,
    progress: fanout::Registration<'o, 'd>,
}

impl<'o, 'r, 'c, 'b, 'app, 'd, B: ?Sized, const ID: u8> Flow<'app, 'o, 'r, 'c, 'b, 'd, B, ID> {
    pub(in crate::channel) fn new(
        handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>,
        lease: channel::Lease<'c, 'd, ID>,
    ) -> Self {
        Self {
            handle,
            lease,
            state: fanout::Registration::new(),
            progress: fanout::Registration::new(),
        }
    }
}

impl<'c, 'b, 'd, B: ?Sized, const ID: u8> Fiber<'d> for Flow<'_, '_, '_, 'c, 'b, 'd, B, ID> {
    type Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (self_, cx) = call.into_parts();
        let this = self_.get_mut();
        let conn = this.handle.adapter();
        let wake = cx.completion();
        let token = cx.region_token();
        let ready = task::ready!(conn.connection().observe().poll_ready(
            token,
            &mut this.state,
            wake,
        ))?;
        let active = match conn.channels().flow_active(token, ready, this.lease) {
            Ok(Some(active)) => active,
            Ok(None) => {
                return task::Poll::Ready(Err(failure::Runtime::from(failure::Error::Closed)));
            }
            Err(error) => return task::Poll::Ready(Err(error)),
        };
        if active {
            task::Poll::Ready(Ok(()))
        } else {
            match conn
                .channels()
                .watch_flow(&mut this.progress, &cx.completion())
            {
                Ok(()) => task::Poll::Pending,
                Err(error) => task::Poll::Ready(Err(failure::Runtime::from(error))),
            }
        }
    }
}
