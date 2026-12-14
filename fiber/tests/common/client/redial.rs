use std::time::Duration;

use dope_test::harness::peer::{self, Stream, TcpAcceptor};

use crate::common::amqp::{Error, Peer, wire::Method};
use crate::common::client::{TUNE, check_no_frame};

#[derive(Debug, PartialEq, Eq)]
pub enum Redial {
    Accepted,
    Elapsed,
}

impl Redial {
    pub fn rejection(stream: &mut &Stream<'_>) -> Result<(), Error> {
        Peer::new(stream).open(TUNE)?;
        assert_eq!(Peer::new(stream).channel()?, 1);
        Method::read(stream)?.check(1, 50, 30)?;
        check_no_frame(stream, "exhausted topology retention")?;
        Method::write(stream, 1, 50, 31, &[0; 4])
    }

    pub(crate) fn observe(acceptor: &mut TcpAcceptor<'_>) -> Result<Self, peer::Error> {
        Ok(match acceptor.accept_for(Duration::from_millis(1_250))? {
            Some(_) => Self::Accepted,
            None => Self::Elapsed,
        })
    }
}
