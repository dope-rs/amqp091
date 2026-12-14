use crate::common::amqp::Error;
use crate::common::amqp::wire::encoded::Encoded;
use crate::common::amqp::wire::{self, Frame, Method};

pub const CONTENT_TYPE: &str = "application/x-amqp-return";
pub const REPLY_CODE: u16 = 312;
pub const REPLY_TEXT: &str = "NO_ROUTE";

pub(crate) fn method(channel: u16, exchange: &str, key: &str) -> Result<Vec<u8>, Error> {
    let mut args = Vec::with_capacity(REPLY_TEXT.len() + exchange.len() + key.len() + 5);
    args.extend_from_slice(&REPLY_CODE.to_be_bytes());
    wire::put_short(&mut args, REPLY_TEXT)?;
    wire::put_short(&mut args, exchange)?;
    wire::put_short(&mut args, key)?;
    Method::try_encode(channel, 60, 50, &args)
}

pub(crate) fn frames(
    channel: u16,
    exchange: &str,
    key: &str,
    chunks: &[&[u8]],
    flags: u16,
    props: &[u8],
) -> Result<Vec<u8>, Error> {
    let mut frames = method(channel, exchange, key)?;
    let size = chunks.iter().map(|chunk| chunk.len() as u64).sum();
    let mut header = Encoded::content(channel, size, flags, props.len())?;
    header.extend(props);
    frames.extend(header.finish()?);
    for chunk in chunks {
        frames.extend_from_slice(&Frame::try_encode(3, channel, chunk)?);
    }
    Ok(frames)
}
