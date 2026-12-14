use crate::common::amqp::Error;
use crate::common::amqp::wire::header::Header;

pub(crate) struct Encoded {
    bytes: Vec<u8>,
    payload_end: usize,
}

impl Encoded {
    pub(super) fn try_new(kind: u8, channel: u16, len: usize) -> Result<Self, Error> {
        let header = Header::new(kind, channel, len)?;
        let capacity = len.checked_add(8).ok_or(Error::Capacity { length: len })?;
        let mut bytes = Vec::with_capacity(capacity);
        bytes.extend_from_slice(header.bytes());
        Ok(Self {
            bytes,
            payload_end: capacity - 1,
        })
    }

    pub(crate) fn content(channel: u16, size: u64, flags: u16, len: usize) -> Result<Self, Error> {
        let mut header = Self::try_new(2, channel, 14 + len)?;
        header.extend(&[0, 60, 0, 0]);
        header.extend(&size.to_be_bytes());
        header.extend(&flags.to_be_bytes());
        Ok(header)
    }

    pub(crate) fn extend(&mut self, bytes: &[u8]) {
        self.bytes.extend_from_slice(bytes);
    }

    pub(super) fn fill(mut self, value: u8) -> Result<Vec<u8>, Error> {
        self.bytes.resize(self.payload_end, value);
        self.finish()
    }

    pub(crate) fn finish(mut self) -> Result<Vec<u8>, Error> {
        if self.bytes.len() != self.payload_end {
            return Err(Error::PayloadLength {
                expected: self.payload_end,
                actual: self.bytes.len(),
            });
        }
        self.bytes.push(super::END);
        Ok(self.bytes)
    }
}
