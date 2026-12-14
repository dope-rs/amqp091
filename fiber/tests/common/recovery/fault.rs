use std::time::Duration;

use dope_test::harness::peer::{self, Stream, TcpAcceptor};

use crate::common::amqp::wire::{Frame, Method};
use crate::common::amqp::{Error, Peer, Tune};
use crate::common::client::Redial;

#[derive(Clone, Copy)]
pub enum Violation<'a> {
    Reply {
        trigger: &'a [u8],
        max: u32,
        code: u16,
    },
    InvalidEnd,
    UndefinedType(u8),
}

impl Violation<'_> {
    pub fn open<'a>(acceptor: &TcpAcceptor<'a>, tune: Tune) -> Result<Stream<'a>, Error> {
        let mut stream = acceptor.accept()?;
        stream.read_wait(Some(Duration::from_secs(5)))?;
        stream.write_wait(Some(Duration::from_secs(5)))?;
        Peer::new(&mut stream).open(tune)?;
        Ok(stream)
    }

    pub fn serve(self, acceptor: &mut TcpAcceptor<'_>) -> Result<(), Error> {
        let max = match self {
            Self::Reply { max, .. } => max,
            _ => 131_072,
        };
        let mut stream = Self::open(acceptor, Tune::new(16, max, 0))?;
        Method::read(&mut stream)?.check(1, 20, 10)?;
        let frame = match self {
            Self::Reply { trigger, code, .. } => {
                stream.write_all(trigger)?;
                return Peer::new(&mut stream).check_close(code);
            }
            Self::InvalidEnd => {
                let mut frame = Frame::try_encode(8, 0, &[])?;
                let length = frame.len();
                *frame
                    .last_mut()
                    .ok_or(Error::Truncated { offset: 1, length })? = 0;
                frame
            }
            Self::UndefinedType(kind) => Frame::try_encode(kind, 0, &[])?,
        };
        stream.write_all(&frame)?;
        match stream.read(&mut [0]) {
            Ok(0) => {}
            Err(peer::Error::Syscall(error)) if error.is_reset() => {}
            Err(error) => return Err(Error::Io(error)),
            Ok(bytes) => {
                return Err(Error::UnexpectedRead {
                    context: "raw frame violation".to_owned(),
                    bytes,
                });
            }
        }
        drop(stream);
        match Redial::observe(acceptor)? {
            Redial::Accepted => Err(Error::Redial),
            Redial::Elapsed => Ok(()),
        }
    }
}
