use std::pin::Pin;
use std::task::Poll;

use dope::core::driver::schedule::ready::wake::fanout;
use dope_amqp091::adapter::channel;
use dope_amqp091::message::field::Table;
use dope_amqp091::{failure, message::ack};
use dope_amqp091_fiber::channel::basic::Consume;
use dope_fiber::task::{Fiber, context::PollCall};

use crate::common::amqp::io::{Read, Write};
use crate::common::amqp::wire::Method;
use crate::common::amqp::{Error, Tune};
use crate::common::basic::delivery;

pub const TUNE: Tune = Tune::new(1, 4096, 0);

#[derive(Clone, Copy)]
pub struct Binding<'a>(pub u16, pub &'a str);

impl<'a> Binding<'a> {
    pub fn request<'b>(self, args: &'b Table) -> Consume<'b>
    where
        'a: 'b,
    {
        delivery::consume("q", self.1, ack::Manual, args)
    }

    pub fn accept(self, stream: &mut (impl Read + Write)) -> Result<(), Error> {
        delivery::accept::<ack::Manual>(stream, self.0, "q", self.1)
    }

    pub fn send(self, stream: &mut impl Write, method: u16, flags: &[u8]) -> Result<(), Error> {
        delivery::reply(stream, self.0, method, self.1, flags)
    }

    pub fn cancel(self, stream: &mut (impl Read + Write)) -> Result<(), Error> {
        Method::read(stream)?.check_cancel(self.0, self.1)?;
        self.send(stream, 31, &[])
    }

    pub fn retire(stream: &mut (impl Read + Write)) -> Result<(), Error> {
        Method::write(stream, 0, 10, 50, &[0, 200, 0, 0, 0, 0, 0])?;
        Method::receive(stream, 0, 10, 51)?;
        Ok(())
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
pub struct Split<H> {
    #[pin]
    #[app]
    primary: H,
    #[pin]
    #[app(optional)]
    idle: Option<H>,
}

impl<H> Split<H> {
    pub const fn new(primary: H) -> Self {
        Self {
            primary,
            idle: None,
        }
    }

    pub fn primary(self: Pin<&Self>) -> Pin<&H> {
        self.project_ref().primary
    }
}

pub struct FlowWaits<'a, 'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b> {
    pub channels: channel::Channels<'o, 'r, 'c, 'b, 'd, 0>,
    pub waits: &'a mut [fanout::Registration<'o, 'd>],
}

impl<'d> Fiber<'d> for FlowWaits<'_, '_, '_, '_, '_, 'd> {
    type Output = Result<(), failure::Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let wake = context.completion();
        for wait in this.waits.iter_mut() {
            this.channels.watch_flow(wait, &wake)?;
        }
        Poll::Ready(Ok(()))
    }
}
