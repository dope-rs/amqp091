use std::cell::Cell;

use o3::buffer::pool;

use crate::failure::{self, wire};
use crate::protocol::method::Encode;
use crate::protocol::wire::Writer;

pub(in crate::service) struct Frames {
    pub(super) regular: pool::Pool,
    pub(super) free: Cell<usize>,
    control: pool::Pool,
}

impl Frames {
    pub(in crate::service) fn new(regular: pool::Pool, control: pool::Pool) -> Self {
        let free = Cell::new(regular.available());
        Self {
            regular,
            free,
            control,
        }
    }

    pub(in crate::service) fn is_ready(&self) -> bool {
        self.regular.available() != 0
    }

    pub(super) fn control(&self) -> Option<Writer> {
        Some(Writer::new(self.control.cursor()?))
    }

    pub(in crate::service) fn reply(
        &self,
        channel: u16,
        method: impl Encode,
    ) -> Result<pool::Cursor, failure::Error> {
        let mut output = self
            .control()
            .ok_or_else(|| failure::Error::Capacity(wire::Capacity::OutboundBuffer))?;
        method.write(&mut output, channel);
        output
            .try_finish()
            .map_err(|error| failure::Error::Capacity(wire::Capacity::Outbound(error)))
    }
}
