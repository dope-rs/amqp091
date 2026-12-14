//! Public AMQP client behavior exercised through the fiber API.

use dope_test::harness::peer;
use std::time::Duration;

use dope_test::harness::peer::{Stream, TcpAcceptor};

use crate::common::amqp::wire::Method;
use crate::common::amqp::{Error, Greeting, Peer, Tune};

pub const TUNE: Tune = Tune::new(16, 131_072, 0);

pub(crate) fn check_no_frame(stream: &Stream<'_>, context: &str) -> Result<(), Error> {
    stream.read_wait(Some(Duration::from_millis(250)))?;
    let mut byte = [0];
    let result = stream.read(&mut byte);
    match result {
        Err(error)
            if matches!(error, peer::Error::TimedOut)
                || matches!(error, peer::Error::Syscall(error) if error.is_block()) => {}
        Err(error) => return Err(Error::Io(error)),
        Ok(bytes) => {
            return Err(Error::UnexpectedRead {
                context: context.to_owned(),
                bytes,
            });
        }
    }
    stream.read_wait(Some(Duration::from_secs(10)))?;
    Ok(())
}

mod redial;
pub use redial::Redial;

#[derive(Clone, Copy, Debug)]
pub enum Terminal {
    Version,
    Locale,
    Blocked,
    Flow,
    Close(bool),
}

impl Terminal {
    pub fn serve(self, acceptor: &mut TcpAcceptor<'_>) -> Result<Redial, Error> {
        let mut stream = acceptor.accept()?;
        stream.read_wait(Some(Duration::from_secs(5)))?;
        stream.write_wait(Some(Duration::from_secs(5)))?;
        let peer = Peer::new(&mut stream);
        match self {
            Self::Close(ack) => {
                peer.open(TUNE)?;
                Method::read(&mut stream)?.check(0, 10, 50)?;
                if ack {
                    Method::write(&mut stream, 0, 10, 51, &[])?;
                }
            }
            Self::Version => {
                peer.preface()?
                    .start(Greeting::new(1, 0, b"PLAIN", b"en_US"))?;
            }
            Self::Locale => {
                peer.preface()?
                    .start(Greeting::new(0, 9, b"PLAIN", b"fr_FR"))?;
            }
            Self::Blocked => peer.preface()?.method(0, 10, 60, &[1, b'x'])?,
            Self::Flow => peer.preface()?.method(1, 20, 20, &[1])?,
        }
        if !matches!(self, Self::Close(_)) {
            let method = matches!(self, Self::Blocked | Self::Flow);
            let read = if method {
                stream.read(&mut [0; 64])
            } else {
                stream.read(&mut [0])
            };
            match read {
                Ok(0) => {}
                Err(peer::Error::Syscall(error))
                    if error.is_reset() || method && error.is_aborted() => {}
                Err(error) => return Err(Error::Io(error)),
                Ok(bytes) => {
                    return Err(Error::UnexpectedRead {
                        context: "rejected handshake".to_owned(),
                        bytes,
                    });
                }
            }
        }
        drop(stream);
        Redial::observe(acceptor).map_err(Error::Io)
    }
}
