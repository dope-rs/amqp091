use std::time::Duration;

use crate::common::amqp::app::Policy;
use crate::common::amqp::wire::encoded::Encoded;
use crate::common::amqp::{Error, Tune};

pub const POLICY: Policy = Policy::new(1, 8, Duration::from_secs(10));
pub const TUNE: Tune = Tune::new(2, 4096, 0);
pub const EXCHANGE: &str = "official-exchange";
pub const ROUTING_KEY: &str = "official.route";
pub const BODY: &[u8] = b"fragmented-body";

pub(crate) fn content_header(channel: u16, size: u64) -> Result<Vec<u8>, Error> {
    Encoded::content(channel, size, 0, 0)?.finish()
}

pub mod delivery;
pub mod returned;
