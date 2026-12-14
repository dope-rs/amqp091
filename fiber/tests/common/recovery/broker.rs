use dope_amqp091::message::{ack, field::Table};
use dope_amqp091_fiber::channel::queue;
use dope_test::harness::peer::Stream;

use crate::common::amqp::wire::{self, Frame, Method};
use crate::common::amqp::{Error, Peer};
use crate::common::basic::{self, delivery};
use crate::common::recovery::TUNE;

#[derive(Clone, Copy)]
pub struct Queue<'a>(pub &'a Table);

impl<'a> Queue<'a> {
    pub fn reply(channel: u16, queue: &str, messages: u32, users: u32) -> Result<Vec<u8>, Error> {
        let mut args = Vec::with_capacity(9 + queue.len());
        wire::put_short(&mut args, queue)?;
        args.extend_from_slice(&messages.to_be_bytes());
        args.extend_from_slice(&users.to_be_bytes());
        Method::try_encode(channel, 50, 11, &args)
    }

    pub fn declare(self, queue: &'a str) -> queue::Declare<'a> {
        queue::Declare {
            queue,
            durable: false,
            exclusive: false,
            auto_delete: false,
            arguments: self.0,
        }
    }

    pub fn anonymous(self) -> queue::Declare<'a> {
        queue::Declare {
            exclusive: true,
            auto_delete: true,
            ..self.declare("")
        }
    }

    pub fn inspect(self, queue: &'a str) -> queue::Inspect<'a> {
        queue::Inspect {
            queue,
            durable: false,
            exclusive: false,
            auto_delete: false,
            arguments: self.0,
        }
    }

    pub fn temporary(self, queue: &'a str) -> queue::Inspect<'a> {
        queue::Inspect {
            exclusive: true,
            auto_delete: true,
            ..self.inspect(queue)
        }
    }
}

pub struct Delivery<'a> {
    pub(crate) channel: u16,
    pub(crate) consumer_tag: &'a str,
    pub(crate) delivery_tag: u64,
    pub(crate) redelivered: bool,
    pub(crate) exchange: &'a str,
    pub(crate) routing_key: &'a str,
    pub(crate) body: &'a [u8],
}

pub(crate) fn delivery_frames(delivery: Delivery<'_>) -> Result<Vec<u8>, Error> {
    let mut args = Vec::with_capacity(
        13 + delivery.consumer_tag.len() + delivery.exchange.len() + delivery.routing_key.len(),
    );
    wire::put_short(&mut args, delivery.consumer_tag)?;
    args.extend_from_slice(&delivery.delivery_tag.to_be_bytes());
    args.push(u8::from(delivery.redelivered));
    wire::put_short(&mut args, delivery.exchange)?;
    wire::put_short(&mut args, delivery.routing_key)?;

    let mut frames = Method::try_encode(delivery.channel, 60, 60, &args)?;
    frames.extend_from_slice(&basic::content_header(
        delivery.channel,
        delivery.body.len() as u64,
    )?);
    if !delivery.body.is_empty() {
        frames.extend_from_slice(&Frame::try_encode(3, delivery.channel, delivery.body)?);
    }
    Ok(frames)
}

pub(crate) fn open_named(
    mut stream: &Stream<'_>,
    channel: u16,
    queue: &str,
    tag: &str,
) -> Result<(), Error> {
    Peer::new(&mut stream).open_channel(channel)?;
    Method::receive(&mut stream, channel, 50, 10)?;
    Method::declared(&mut stream, channel, queue)?;
    delivery::accept::<ack::Manual>(&mut stream, channel, queue, tag)
}

impl Delivery<'_> {
    pub fn tagged(tag: u64, body: &[u8]) -> Result<Vec<u8>, Error> {
        delivery_frames(Delivery {
            channel: 1,
            consumer_tag: "tag",
            delivery_tag: tag,
            redelivered: false,
            exchange: "",
            routing_key: "rk",
            body,
        })
    }

    pub fn open_tagged(stream: &Stream<'_>) -> Result<(), Error> {
        TUNE.open(stream, 5)?;
        open_named(stream, 1, "q", "tag")
    }

    pub fn ack_tag(method: &Method) -> Result<u64, Error> {
        let prefix = method.1.first_chunk::<12>().ok_or(Error::Truncated {
            offset: 12,
            length: method.1.len(),
        })?;
        Ok(u64::from_be_bytes(
            prefix[4..12].try_into().map_err(Error::Slice)?,
        ))
    }
}
