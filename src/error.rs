use dope_fiber::{ask, time};
use o3::proof::outcome;
use std::{error, fmt};

impl From<crate::Fault> for Error {
    fn from(value: crate::Fault) -> Self {
        Self::Fault(value)
    }
}

impl From<ask::Full> for Error {
    fn from(value: ask::Full) -> Self {
        Self::Full(value)
    }
}

impl From<time::Elapsed> for Error {
    fn from(late: time::Elapsed) -> Self {
        if late.sent {
            Self::Unknown {
                name: "",
                why: None,
            }
        } else {
            Self::Late
        }
    }
}

/// why an operation failed
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// the connection or the channel ended first
    Fault(crate::Fault),
    /// too many operations wait
    Full(ask::Full),
    /// timed out; nothing has changed at the broker
    Late,
    /// no answer came; the broker may have done it
    Unknown {
        name: &'static str,
        why: Option<crate::Fault>,
    },
    /// the broker refused it and closed the channel
    Closed {
        code: u16,
        text: Box<str>,
        class: u16,
        method: u16,
    },
    /// every channel number is in use
    Channels(u16),
    /// the channel is closed
    Stale(u16),
    /// the broker could not store the message
    Nack,
    /// no queue takes a `mandatory` message
    Returned {
        code: u16,
        text: Box<str>,
    },
    /// too many bytes for a field, a frame or `room`
    Long {
        need: usize,
        most: usize,
    },
    /// bytes that are not valid AMQP
    Broken(&'static str),
    Utf8(std::str::Utf8Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fault(e) => e.fmt(f),
            Self::Full(e) => e.fmt(f),
            Self::Late => f.write_str("AMQP operation timed out"),
            Self::Unknown { name, why } => {
                if !name.is_empty() {
                    write!(f, "{name}: ")?;
                }
                f.write_str("unconfirmed, the broker may have taken it, ")?;
                match why {
                    Some(fault) => fault.fmt(f),
                    None => f.write_str("no answer in the time given"),
                }
            }
            Self::Closed {
                code,
                text,
                class,
                method,
            } => write!(f, "Broker refused {class}.{method} with {code}: {text}"),
            Self::Channels(n) => write!(f, "No AMQP channel available (limit {n})"),
            Self::Stale(n) => write!(f, "AMQP channel {n} is no longer open"),
            Self::Nack => f.write_str("Broker rejected the publication"),
            Self::Returned { code, text } => {
                write!(f, "Broker returned the publication with {code}: {text}")
            }
            Self::Long { need, most } => write!(f, "AMQP needs {need} bytes, limit is {most}"),
            Self::Broken(reason) => write!(f, "Invalid AMQP data: {reason}"),
            Self::Utf8(error) => error.fmt(f),
        }
    }
}

impl Error {
    /// the broker may have done it
    pub fn is_unsure(&self) -> bool {
        matches!(self, Self::Unknown { .. })
    }

    /// it was not done; it may work later
    pub fn is_away(&self) -> bool {
        use dope_manifold::desk::Miss;
        match self {
            Self::Fault(fault) => !matches!(
                fault,
                crate::Fault::Miss(Miss::Long) | crate::Fault::Tls(_) | crate::Fault::Broken(_)
            ),
            Self::Late => true,
            _ => false,
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        if self.is_unsure() {
            use dope::Unsure;
            Some(&Unsure)
        } else if self.is_away() {
            use dope::Away;
            Some(&Away)
        } else {
            None
        }
    }
}

impl From<outcome::Dearth<usize, usize>> for Error {
    fn from(short: outcome::Dearth<usize, usize>) -> Self {
        let outcome::Dearth { need, spare: most } = short;
        Self::Long { need, most }
    }
}
