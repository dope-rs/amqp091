use crate::common::amqp::Tune;

pub const TUNE: Tune = Tune::new(1, 4096, 0);

mod blocked;
pub use blocked::Blocked;

pub mod commit;
