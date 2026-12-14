use crate::common::amqp::io::{Read, Write};

use crate::common::amqp::phase::Preface;
use crate::common::amqp::wire::{Frame, Method};
use crate::common::amqp::{Error, Greeting, Tune, wire};

/// Borrowed broker peer at the beginning of an AMQP handshake.
#[repr(transparent)]
pub struct Peer<'a, IO> {
    io: &'a mut IO,
}

impl<'a, IO> Peer<'a, IO> {
    pub const fn new(io: &'a mut IO) -> Self {
        Self { io }
    }
}

impl<'a, IO: Read> Peer<'a, IO> {
    pub fn preface(self) -> Result<Preface<'a, IO>, Error> {
        let mut actual = [0; 8];
        self.io.read_exact(&mut actual)?;
        if actual != *b"AMQP\0\0\x09\x01" {
            return Err(Error::Preface(actual));
        }
        Ok(Preface { io: self.io })
    }
}

impl<IO: Read> Peer<'_, IO> {
    pub fn purge(self, channel: u16, name: &str) -> Result<(), Error> {
        let method = Method::receive(self.io, channel, 50, 30)?;
        let (actual, _) = wire::short(method.payload(), 6)?;
        wire::check(actual.as_bytes(), name.as_bytes())
    }

    pub fn mandatory(
        self,
        channel: u16,
        exchange: &str,
        key: &str,
        body: &[u8],
        mime: Option<&str>,
    ) -> Result<(), Error> {
        let method = Method::read(self.io)?;
        method.check(channel, 60, 40)?;
        let (actual, offset) = wire::short(&method.1, 6)?;
        wire::check(actual.as_bytes(), exchange.as_bytes())?;
        let (actual, offset) = wire::short(&method.1, offset)?;
        wire::check(actual.as_bytes(), key.as_bytes())?;
        let flags = method.1.get(offset).ok_or(Error::Truncated {
            offset,
            length: method.1.len(),
        })?;
        wire::check(&[flags & 3], &[1])?;

        let frame = Frame::read(self.io)?;
        frame.check(2, channel)?;
        let (header, tail) = frame
            .payload()
            .split_first_chunk::<12>()
            .ok_or(Error::Truncated {
                offset: 12,
                length: frame.payload().len(),
            })?;
        wire::check(&header[..4], &[0, 60, 0, 0])?;
        wire::check(&header[4..12], &(body.len() as u64).to_be_bytes())?;
        let mut props = Vec::new();
        props.extend_from_slice(&(if mime.is_some() { 1_u16 << 15 } else { 0 }).to_be_bytes());
        if let Some(expected) = mime {
            wire::put_short(&mut props, expected)?;
        }
        wire::check(tail, &props)?;
        Frame::read_body(self.io, channel, body)
    }

    pub fn publish(self, channel: u16, route: &str, body: &[u8]) -> Result<(), Error> {
        let publish = Method::read(self.io)?;
        publish.check(channel, 60, 40)?;
        wire::check(
            wire::route_key(publish.payload())?.as_bytes(),
            route.as_bytes(),
        )?;

        let frame = Frame::read(self.io)?;
        frame.check(2, channel)?;
        let header = frame
            .payload()
            .first_chunk::<12>()
            .ok_or(Error::Truncated {
                offset: 12,
                length: frame.payload().len(),
            })?;
        wire::check(&header[..2], &60u16.to_be_bytes())?;
        wire::check(&header[4..12], &(body.len() as u64).to_be_bytes())?;
        Frame::read_body(self.io, channel, body)
    }
}

impl<IO: Read + Write> Peer<'_, IO> {
    /// Completes the canonical PLAIN/en_US server handshake.
    pub fn open(self, tune: Tune) -> Result<(), Error> {
        let started = self.preface()?.start(Greeting::PLAIN)?.recv()?;
        let open = started.tune(tune)?.recv()?;
        open.recv()?.send()
    }

    pub fn channel(self) -> Result<u16, Error> {
        let method = Method::read(self.io)?;
        let channel = method.channel();
        method.check(channel, 20, 10)?;
        Method::write(self.io, channel, 20, 11, &[0, 0, 0, 0])?;
        Ok(channel)
    }

    pub fn open_channel(self, channel: u16) -> Result<(), Error> {
        Method::receive(self.io, channel, 20, 10)?;
        Method::write(self.io, channel, 20, 11, &[0; 4])
    }

    pub fn reopen_pair(self) -> Result<(), Error> {
        let open = Method::read(self.io)?;
        let first = open.channel();
        open.check(first, 20, 10)?;
        let other = match first {
            1 => 2,
            2 => 1,
            channel => return Err(Error::RecoveredChannel(channel)),
        };
        Method::write(self.io, first, 20, 11, &[0; 4])?;
        self.open_channel(other)
    }

    pub fn close(self) -> Result<(), Error> {
        Method::read(self.io)?.check(0, 10, 50)?;
        Method::write(self.io, 0, 10, 51, &[])
    }

    pub fn check_close(self, code: u16) -> Result<(), Error> {
        let close = Method::read(self.io)?;
        close.check(0, 10, 50)?;
        let prefix = close.1.first_chunk::<6>().ok_or(Error::Truncated {
            offset: 6,
            length: close.1.len(),
        })?;
        wire::check(&prefix[4..6], &code.to_be_bytes())?;
        Method::write(self.io, 0, 10, 51, &[])
    }

    pub fn confirm(self, channel: u16) -> Result<(), Error> {
        Method::read(self.io)?.check(channel, 85, 10)?;
        Method::write(self.io, channel, 85, 11, &[])
    }
}
