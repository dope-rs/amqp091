use std::mem;

use o3::mem::rc;

use crate::failure::wire;
use crate::failure::wire::turn::Consumer;
use crate::protocol::wire::text::{resident, short};
use crate::state::channel::consumer;
use crate::state::channel::consumer::storage::registry::Reserved;

pub(crate) struct Named<'a, 'b, 'd, const ID: u8> {
    pub(in crate::state::channel::consumer) entry: Reserved<'a, 'b, 'd, ID>,
}

pub(crate) struct Fresh<'a, 'b, 'd, 'n, const ID: u8> {
    pub(in crate::state::channel::consumer) entry: Reserved<'a, 'b, 'd, ID>,
    pub(in crate::state::channel::consumer) name: short::Short<'n>,
    pub(in crate::state::channel::consumer) hash: u64,
}

pub(crate) enum Fault<'b, 'd> {
    Mismatch(consumer::Mismatch<'b, 'd>),
    Protocol(wire::Fault),
    Retain(rc::Error),
}

impl<'b, 'd> From<consumer::Mismatch<'b, 'd>> for Fault<'b, 'd> {
    fn from(error: consumer::Mismatch<'b, 'd>) -> Self {
        Self::Mismatch(error)
    }
}

impl<'b, 'd, const ID: u8> Named<'_, 'b, 'd, ID> {
    pub(crate) fn try_commit(self) -> Result<resident::Short<'b, 'd>, rc::Error> {
        let tag = self.entry.get().spec.try_tag()?;
        self.entry.commit().status = Consumer::Active;
        Ok(tag)
    }

    pub(crate) fn retire(self) {
        self.entry.commit().status = Consumer::Retiring;
    }
}

impl<'b, 'd, const ID: u8> Fresh<'_, 'b, 'd, '_, ID> {
    pub(crate) fn commit(mut self, writer: resident::Writer<'b>) -> resident::Short<'b, 'd> {
        let (stored, tag) = writer.commit_pair(self.name, self.hash);
        let slot = self.entry.get_mut();
        slot.spec.set_tag(stored);
        self.entry.commit().status = Consumer::Active;
        tag.into()
    }

    pub(crate) fn retire(mut self, writer: resident::Writer<'b>) {
        let tag = writer.commit(self.name, self.hash);
        let slot = self.entry.get_mut();
        slot.spec.set_tag(tag);
        self.entry.commit().status = Consumer::Retiring;
    }
}

const _: () = {
    assert!(mem::size_of::<Named<'_, '_, '_, 0>>() == 6 * mem::size_of::<usize>());
    assert!(mem::size_of::<Fresh<'_, '_, '_, '_, 0>>() == 9 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<Result<Fresh<'_, '_, '_, '_, 0>, Fault<'_, '_>>>()
            == 9 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Result<Named<'_, '_, '_, 0>, Fault<'_, '_>>>()
            == 6 * mem::size_of::<usize>()
    );
};
