use dope::core::driver::schedule::ready::wake::store;
use o3::base::cell::region;
use o3::depot::arena::linked::fifo;
use o3::depot::map::keyed;

use crate::failure::wire::turn::Consumer;
use crate::protocol::topology::records::consumer::Record;
use crate::protocol::wire::Fingerprint;
use crate::protocol::wire::text::short;
use crate::state::layout;

#[repr(C)]
pub(in crate::state::channel::consumer) struct Slot<'b, 'd, const ID: u8> {
    pub(in crate::state::channel::consumer) spec: Record<'b, 'd, ID>,
    pub(in crate::state::channel::consumer) queue: fifo::Fifo<region::Identity<'b>>,
    pub(in crate::state::channel::consumer) waker: store::Entry<'d>,
    pub(in crate::state::channel::consumer) status: Consumer,
}

impl<'b, 'd, const ID: u8> Slot<'b, 'd, ID> {
    pub(in crate::state::channel::consumer) fn pending(spec: Record<'b, 'd, ID>) -> Self {
        Self {
            spec,
            queue: fifo::Fifo::new(),
            waker: store::Entry::empty(),
            status: Consumer::Pending,
        }
    }

    pub(in crate::state::channel::consumer) fn tag(&self) -> short::Short<'_> {
        self.spec.tag()
    }

    pub(in crate::state::channel::consumer) const fn buffered(&self) -> u64 {
        self.queue.len() as u64
    }
}

#[derive(Clone, Copy)]
pub(in crate::state::channel::consumer) struct ByTag<'a> {
    pub(in crate::state::channel::consumer) tag: &'a str,
    pub(in crate::state::channel::consumer) hash: u64,
}

impl<'a> ByTag<'a> {
    pub(in crate::state::channel::consumer) fn of(tag: &'a str) -> Self {
        Self {
            tag,
            hash: Fingerprint::of(tag.as_bytes()).get(),
        }
    }
}

impl<const ID: u8> keyed::Cell for Slot<'_, '_, ID> {
    fn home(&self) -> u64 {
        ByTag::of(self.tag().value()).hash
    }
}

impl<'b, 'd, const ID: u8> keyed::Probe<Slot<'b, 'd, ID>> for ByTag<'_> {
    fn hash(self) -> u64 {
        self.hash
    }

    fn same<'i>(self, item: &'i Slot<'b, 'd, ID>) -> Option<&'i Slot<'b, 'd, ID>> {
        (item.tag().value() == self.tag).then_some(item)
    }
}

impl<const ID: u8> AsRef<str> for Slot<'_, '_, ID> {
    fn as_ref(&self) -> &str {
        self.tag().value()
    }
}

const _: () = layout::Layout::u64_words(8).prove::<Slot<'_, '_, 0>>();
