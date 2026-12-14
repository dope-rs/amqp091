use std::io;

use dope::core::io::Reader;
use o3::alloc;
use o3::buffer::write::{Sink, Staged};

use crate::service::content::{payload, pending};

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Body<'a, 'b, 'd>(&'a payload::Payload<'b, 'd>);

impl<'a, 'b, 'd> Body<'a, 'b, 'd> {
    pub(crate) fn new<K: pending::Schema>(lease: &'a pending::Lease<'_, 'b, 'd, K>) -> Self {
        Self(lease.payload())
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn as_slice(&self) -> Option<&'a [u8]> {
        self.0.as_slice()
    }

    pub fn chunks(&self) -> impl Iterator<Item = &'a [u8]> + 'a {
        self.0.chunks()
    }

    pub fn try_to_vec(&self) -> Result<Vec<u8>, alloc::Error> {
        let mut body = Vec::new();
        let mut stage = Staged::try_reserve(&mut body, self.len())?;
        for chunk in self.chunks() {
            if stage.write_slice(chunk).is_err() {
                unreachable!("body");
            }
        }
        stage.commit();
        Ok(body)
    }

    /// Reads retained body segments without materializing a contiguous copy.
    pub fn reader(self) -> impl io::BufRead + 'a
    where
        'd: 'a,
    {
        Reader::new(self.0.chunks())
    }
}

impl PartialEq<[u8]> for Body<'_, '_, '_> {
    fn eq(&self, mut other: &[u8]) -> bool {
        if self.len() != other.len() {
            return false;
        }
        for chunk in self.chunks() {
            let Some(rest) = other.strip_prefix(chunk) else {
                return false;
            };
            other = rest;
        }
        true
    }
}

const _: () = assert!(size_of::<Body<'static, 'static, 'static>>() == size_of::<usize>());
const _: () = assert!(
    size_of::<Reader<'static, payload::Chunks<'static, 'static>>>()
        == size_of::<payload::Chunks<'static, 'static>>() + size_of::<&'static [u8]>()
);
