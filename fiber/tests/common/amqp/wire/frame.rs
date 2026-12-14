use crate::common::amqp::io::Read;

use crate::common::amqp::Error;
use crate::common::amqp::wire::encoded::Encoded;
use crate::common::amqp::wire::header::Header;
use crate::common::amqp::wire::{self, Method};
use crate::common::basic::{self, returned};

/// One independently decoded AMQP frame.
pub struct Frame(pub(crate) u8, pub(crate) u16, pub(crate) Vec<u8>);

impl Frame {
    pub const PROPERTY_BYTES: usize = 20;

    /// Encodes one frame in a single owned buffer.
    pub fn try_encode(kind: u8, channel: u16, payload: &[u8]) -> Result<Vec<u8>, Error> {
        let mut encoded = Encoded::try_new(kind, channel, payload.len())?;
        encoded.extend(payload);
        encoded.finish()
    }

    pub fn table(channel: u16, size: u64, bytes: u32) -> Result<Vec<u8>, Error> {
        let mut header = Encoded::content(channel, size, 1 << 13, bytes as usize)?;
        header.extend(&(bytes - 4).to_be_bytes());
        header.extend(&[1, b'x', b'S']);
        header.extend(&(bytes - 11).to_be_bytes());
        header.fill(b'x')
    }

    pub(crate) const fn frame_type(&self) -> u8 {
        self.0
    }

    pub fn payload(&self) -> &[u8] {
        &self.2
    }

    pub(crate) fn check(&self, kind: u8, channel: u16) -> Result<(), Error> {
        let expected = (kind, channel);
        let actual = (self.0, self.1);
        if actual == expected {
            Ok(())
        } else {
            Err(Error::Frame { expected, actual })
        }
    }

    pub(crate) fn read_body(
        source: &mut impl Read,
        channel: u16,
        expected: &[u8],
    ) -> Result<(), Error> {
        let mut received = Vec::with_capacity(expected.len());
        while received.len() < expected.len() {
            let frame = Self::read(source)?;
            frame.check(3, channel)?;
            received.extend_from_slice(frame.payload());
        }
        super::check(&received, expected)
    }

    /// Reads one complete frame and owns its payload once.
    pub fn read(source: &mut impl Read) -> Result<Self, Error> {
        let header = Header::read(source)?;
        let length = header.length() as usize;
        let mut payload = vec![0_u8; length];
        source.read_exact(&mut payload)?;
        let mut end = [0_u8; 1];
        source.read_exact(&mut end)?;
        if end[0] != super::END {
            return Err(Error::FrameEnd(end[0]));
        }
        Ok(Self(header.frame_type(), header.channel(), payload))
    }

    pub fn returned(
        channel: u16,
        exchange: &str,
        key: &str,
        chunks: &[&[u8]],
        mime: Option<&str>,
    ) -> Result<Vec<u8>, Error> {
        let mut props = Vec::new();
        let flags = match mime {
            Some(value) => {
                wire::put_short(&mut props, value)?;
                1 << 15
            }
            None => 0,
        };
        returned::frames(channel, exchange, key, chunks, flags, &props)
    }

    pub fn close(
        channel: u16,
        code: u16,
        text: &str,
        class: u16,
        method: u16,
    ) -> Result<Vec<u8>, Error> {
        let mut args = Vec::with_capacity(7 + text.len());
        args.extend_from_slice(&code.to_be_bytes());
        wire::put_short(&mut args, text)?;
        args.extend_from_slice(&class.to_be_bytes());
        args.extend_from_slice(&method.to_be_bytes());
        Method::try_encode(channel, 20, 40, &args)
    }

    pub fn properties(channel: u16, value: &[u8; 3], chunks: &[&[u8]]) -> Result<Vec<u8>, Error> {
        let [a, b, c] = *value;
        let property: [u8; Self::PROPERTY_BYTES] = [
            3, a, b, c, 0, 0, 0, 10, 1, b'x', b'S', 0, 0, 0, 3, a, b, c, 2, 9,
        ];
        returned::frames(
            channel,
            "",
            "",
            chunks,
            (1 << 15) | (1 << 13) | (1 << 12) | (1 << 11),
            &property,
        )
    }

    pub fn deliver(channel: u16, consumer: &str, tag: u64) -> Result<Vec<u8>, Error> {
        let mut args = Vec::with_capacity(consumer.len() + 14);
        wire::put_short(&mut args, consumer)?;
        args.extend_from_slice(&tag.to_be_bytes());
        args.extend_from_slice(&[0, 0, 0]);
        Method::try_encode(channel, 60, 60, &args)
    }

    pub fn delivery(channel: u16, consumer: &str, tag: u64, byte: u8) -> Result<Vec<u8>, Error> {
        let mut frames = Self::deliver(channel, consumer, tag)?;
        frames.extend_from_slice(&basic::content_header(channel, 1)?);
        frames.extend_from_slice(&Self::try_encode(3, channel, &[byte])?);
        Ok(frames)
    }
}
