use std::time::Duration;

use dope_test::harness::peer::{Stream, TcpAcceptor};

use crate::common::amqp::wire::{Method, short};
use crate::common::amqp::{Error, Peer};

/// Server limits offered by Connection.Tune.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Tune {
    channels: u16,
    frame: u32,
    interval: u16,
}

impl Tune {
    pub const fn new(channels: u16, frame: u32, interval: u16) -> Self {
        Self {
            channels,
            frame,
            interval,
        }
    }

    pub(crate) const fn parts(self) -> (u16, u32, u16) {
        (self.channels, self.frame, self.interval)
    }

    pub fn accept<'a>(self, acceptor: &TcpAcceptor<'a>, seconds: u64) -> Result<Stream<'a>, Error> {
        let stream = acceptor.accept()?;
        self.open(&stream, seconds)?;
        Ok(stream)
    }

    pub fn open(self, mut stream: &Stream<'_>, seconds: u64) -> Result<(), Error> {
        let wait = Some(Duration::from_secs(seconds));
        stream.read_wait(wait)?;
        stream.write_wait(wait)?;
        Peer::new(&mut stream).open(self)
    }

    pub fn fill_egress<const N: usize>(
        self,
        stream: &mut &Stream<'_>,
        channels: u16,
        names: Option<[&str; N]>,
    ) -> Result<(), Error> {
        Peer::new(stream).open(self)?;
        for id in 1..=channels {
            Peer::new(stream).open_channel(id)?;
        }
        let mut seen = [false; N];
        for _ in 0..N {
            let purge = Method::read(stream)?;
            let id = purge.channel();
            purge.check(id, 50, 30)?;
            let index = usize::from(id);
            assert!((1..=N).contains(&index));
            assert!(
                !std::mem::replace(&mut seen[index - 1], true),
                "duplicate purge {id}"
            );
            if let Some(queues) = &names {
                assert_eq!(short(purge.payload(), 6)?.0, queues[index - 1]);
            }
        }
        for id in 1..=N as u16 {
            Method::write(stream, id, 50, 31, &[0; 4])?;
        }
        Ok(())
    }
}
