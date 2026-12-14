use dope_amqp091::message::ack;

use crate::common::amqp::io::{Read, Write};

use crate::common::amqp::wire::Frame;
use crate::common::amqp::wire::encoded::Encoded;
use crate::common::amqp::wire::header::Header;
use crate::common::amqp::wire::route::Route;
use crate::common::amqp::wire::segments;
use crate::common::amqp::{Error, wire};

/// One independently decoded AMQP method frame.
pub struct Method(pub(crate) u16, pub(crate) Vec<u8>);

impl Method {
    /// Encodes one method frame in a single owned buffer.
    pub fn try_encode(
        channel: u16,
        class: u16,
        method: u16,
        args: &[u8],
    ) -> Result<Vec<u8>, Error> {
        let len = args.len() + 4;
        let mut encoded = Encoded::try_new(super::METHOD, channel, len)?;
        encoded.extend(&class.to_be_bytes());
        encoded.extend(&method.to_be_bytes());
        encoded.extend(args);
        encoded.finish()
    }

    /// Writes one method frame from borrowed segments without allocation.
    pub fn write(
        sink: &mut impl Write,
        channel: u16,
        class: u16,
        method: u16,
        args: &[u8],
    ) -> Result<(), Error> {
        let len = args.len() + 4;
        let header = Header::new(wire::METHOD, channel, len)?;
        let class = class.to_be_bytes();
        let method = method.to_be_bytes();
        let route = [class[0], class[1], method[0], method[1]];
        let tail = [wire::END];
        segments::write([header.bytes(), &route, args, &tail], sink)
    }

    pub(crate) fn write_parts(
        sink: &mut impl Write,
        channel: u16,
        class: u16,
        method: u16,
        args: &[&[u8]],
    ) -> Result<(), Error> {
        if args.len() > 5 {
            return Err(Error::Parts(args.len()));
        }
        let mut len = 4_usize;
        for arg in args {
            let Some(next) = len.checked_add(arg.len()) else {
                return Err(Error::Capacity { length: arg.len() });
            };
            len = next;
        }
        let header = Header::new(wire::METHOD, channel, len)?;
        let class = class.to_be_bytes();
        let method = method.to_be_bytes();
        let route = [class[0], class[1], method[0], method[1]];
        let tail = [wire::END];
        let mut parts: [&[u8]; 8] = [&[]; 8];
        parts[0] = header.bytes();
        parts[1] = &route;
        let end = args.len() + 2;
        parts[2..end].copy_from_slice(args);
        parts[7] = &tail;
        segments::write(parts, sink)
    }

    /// Reads one complete method frame and owns its payload once.
    pub fn read(source: &mut impl Read) -> Result<Self, Error> {
        Self::try_from(Frame::read(source)?)
    }

    pub fn receive(
        source: &mut impl Read,
        channel: u16,
        class: u16,
        method: u16,
    ) -> Result<Self, Error> {
        let frame = Self::read(source)?;
        frame.check(channel, class, method)?;
        Ok(frame)
    }

    pub fn declared(sink: &mut impl Write, channel: u16, name: &str) -> Result<(), Error> {
        let len = u8::try_from(name.len()).map_err(Error::Length)?;
        Self::write_parts(sink, channel, 50, 11, &[&[len], name.as_bytes(), &[0; 8]])
    }

    pub const fn channel(&self) -> u16 {
        self.0
    }

    pub fn payload(&self) -> &[u8] {
        &self.1
    }

    pub fn class(&self) -> u16 {
        u16::from_be_bytes([self.1[0], self.1[1]])
    }

    pub fn method(&self) -> u16 {
        u16::from_be_bytes([self.1[2], self.1[3]])
    }

    /// Checks the exact method route without allocating on success.
    pub fn check(&self, channel: u16, class: u16, method: u16) -> Result<(), Error> {
        let expected = Route::new(channel, class, method);
        let actual = Route::new(self.channel(), self.class(), self.method());
        if actual == expected {
            Ok(())
        } else {
            Err(Error::route(expected, actual))
        }
    }

    pub fn check_cancel(&self, channel: u16, tag: &str) -> Result<(), Error> {
        self.check(channel, 60, 30)?;
        let (actual, offset) = wire::short(&self.1, 4)?;
        wire::check(actual.as_bytes(), tag.as_bytes())?;
        let flag = self.1.get(offset).ok_or(Error::Truncated {
            offset,
            length: self.1.len(),
        })?;
        wire::check(&[*flag], &[0])
    }

    pub fn consumer(&self, channel: u16, tag: &str) -> Result<(), Error> {
        self.check(channel, 60, 20)?;
        let (_, offset) = wire::short(&self.1, 6)?;
        let (actual, _) = wire::short(&self.1, offset)?;
        wire::check(actual.as_bytes(), tag.as_bytes())
    }

    pub fn bind(&self, queue: &str, route: &str) -> Result<(), Error> {
        self.check(1, 50, 20)?;
        let (actual, offset) = wire::short(&self.1, 6)?;
        wire::check(actual.as_bytes(), queue.as_bytes())?;
        let (_, offset) = wire::short(&self.1, offset)?;
        let (actual, _) = wire::short(&self.1, offset)?;
        wire::check(actual.as_bytes(), route.as_bytes())?;
        Ok(())
    }

    pub fn consume(&self, queue: &str, tag: &str) -> Result<(), Error> {
        self.check(1, 60, 20)?;
        let (actual, offset) = wire::short(&self.1, 6)?;
        wire::check(actual.as_bytes(), queue.as_bytes())?;
        let (actual, _) = wire::short(&self.1, offset)?;
        wire::check(actual.as_bytes(), tag.as_bytes())?;
        Ok(())
    }

    pub fn consume_ack<M: ack::Mode>(
        &self,
        channel: u16,
        queue: &str,
        tag: &str,
    ) -> Result<(), Error> {
        self.check(channel, 60, 20)?;
        let (actual, offset) = wire::short(&self.1, 6)?;
        wire::check(actual.as_bytes(), queue.as_bytes())?;
        let (actual, offset) = wire::short(&self.1, offset)?;
        wire::check(actual.as_bytes(), tag.as_bytes())?;
        let flags = self.1.get(offset).ok_or(Error::Truncated {
            offset,
            length: self.1.len(),
        })?;
        let expected = if M::NO_ACK { 0b10 } else { 0 };
        wire::check(&[*flags], &[expected])
    }
}

impl TryFrom<Frame> for Method {
    type Error = Error;

    fn try_from(frame: Frame) -> Result<Self, Self::Error> {
        if frame.frame_type() != super::METHOD {
            return Err(Error::FrameType(frame.frame_type()));
        }
        if frame.payload().len() < 4 {
            return Err(Error::MethodLength(frame.payload().len()));
        }
        Ok(Self(frame.1, frame.2))
    }
}
