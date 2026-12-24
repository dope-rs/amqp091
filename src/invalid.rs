use dope_dns::invalid;
use dope_manifold::io::layer;
use dope_sys::kernel;
use std::{error, fmt, time};

#[derive(Debug)]
pub enum Config {
    Host(invalid::Name),
    Resolve(dope::Parse),
    Native(kernel::Error),
    Login(crate::Error),
    Beat(time::Duration),
    Tls(layer::Refused),
    /// `secure` at a pool that names no TLS
    Bare,
}

impl From<dope::Parse> for Config {
    fn from(reason: dope::Parse) -> Self {
        Self::Resolve(reason)
    }
}

impl From<kernel::Error> for Config {
    fn from(code: kernel::Error) -> Self {
        Self::Native(code)
    }
}

impl fmt::Display for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Host(e) => write!(f, "Invalid AMQP host ({e})"),
            Self::Resolve(e) => write!(f, "Cannot resolve the AMQP host ({e})"),
            Self::Native(e) => write!(f, "Cannot reserve memory for AMQP ({e})"),
            Self::Login(e) => e.fmt(f),
            Self::Beat(d) => write!(
                f,
                "Use whole heartbeat seconds up to 65535 instead of {d:?}"
            ),
            Self::Tls(e) => e.fmt(f),
            Self::Bare => f.write_str(
                "secure needs a TLS at its pool, as in fiber::Over<amqp091::Broker, dope_tls::Rustls>",
            ),
        }
    }
}

impl error::Error for Config {}
