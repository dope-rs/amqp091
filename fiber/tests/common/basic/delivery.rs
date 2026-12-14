use dope_amqp091::config;
use dope_amqp091::message::{ack, field::Table};
use dope_amqp091_fiber::channel::basic::Consume;

use crate::common::amqp::Error;
use crate::common::amqp::io::{Read, Write};
use crate::common::amqp::wire::Method;

pub(crate) fn capacity(
    channels: usize,
    methods: usize,
    readers: usize,
    queued: usize,
    frames: usize,
) -> config::Capacity {
    config::Capacity::default()
        .channels(channels)
        .channel(config::Channel::new(methods, 1, readers, queued, 1))
        .egress(config::Egress::new(frames, 4096))
}

pub(crate) fn consume<'a, M>(
    queue: &'a str,
    tag: &'a str,
    ack: M,
    args: &'a Table,
) -> Consume<'a, M> {
    Consume {
        queue,
        consumer_tag: tag,
        no_local: false,
        ack,
        exclusive: false,
        arguments: args,
    }
}

pub(crate) fn accept<M: ack::Mode>(
    stream: &mut (impl Read + Write),
    channel: u16,
    queue: &str,
    tag: &str,
) -> Result<(), Error> {
    Method::read(stream)?.consume_ack::<M>(channel, queue, tag)?;
    reply(stream, channel, 21, tag, &[])
}

pub(crate) fn reply(
    stream: &mut impl Write,
    channel: u16,
    method: u16,
    tag: &str,
    flags: &[u8],
) -> Result<(), Error> {
    let len = u8::try_from(tag.len()).map_err(Error::Length)?;
    Method::write_parts(
        stream,
        channel,
        60,
        method,
        &[&[len], tag.as_bytes(), flags],
    )
}
