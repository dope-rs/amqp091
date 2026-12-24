use dope_manifold::{desk, io::layer};
use std::fmt;

/// why a connection or a channel ended
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    /// it could not connect, or was lost
    Miss(desk::Miss),
    /// the login was refused
    Denied(&'static crate::Error),
    /// closed by the broker with this code, or 200 by us
    Closed(u16),
    Broken(&'static str),
    /// nothing came for two heartbeats
    Silent,
    Late,
    Tls(layer::Fault),
    Dns(dope_dns::Fault),
}

impl From<dope_dns::Fault> for Fault {
    fn from(value: dope_dns::Fault) -> Self {
        Self::Dns(value)
    }
}

impl From<desk::Miss> for Fault {
    fn from(value: desk::Miss) -> Self {
        Self::Miss(value)
    }
}

impl From<layer::Fault> for Fault {
    fn from(value: layer::Fault) -> Self {
        Self::Tls(value)
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Miss(e) => write!(f, "AMQP connection failed: {e}"),
            Self::Denied(e) => write!(f, "AMQP login refused: {e}"),
            Self::Closed(code) => write!(f, "Broker closed AMQP with code {code}"),
            Self::Broken(reason) => write!(f, "Invalid AMQP data: {reason}"),
            Self::Silent => f.write_str("Broker missed two heartbeat intervals"),
            Self::Late => f.write_str("AMQP connection timed out"),
            Self::Tls(e) => e.fmt(f),
            Self::Dns(e) => e.fmt(f),
        }
    }
}
