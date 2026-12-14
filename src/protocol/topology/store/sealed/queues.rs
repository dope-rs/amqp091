use std::marker;

use o3::alloc;
use o3::depot::{
    arena::slab,
    arena::slab::entries::Interior,
    map::{
        Entry,
        keyed::{self, Cells},
    },
};

use crate::failure::{self, wire};
use crate::permits;
use crate::protocol::topology::{Record, plan::Set, records::queue, store::Owner};
use crate::protocol::wire::{Fingerprint, text::short};

pub(crate) struct QueueHold<'c, 'b, 'd, const ID: u8> {
    entry: slab::raw::Vacant<'c, queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, Interior>,
    owner: Owner<'d, ID>,
    scope: marker::PhantomData<fn(&'c ()) -> &'c ()>,
}

type Values<'b, 'd> = slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>;

struct Name<'d, const ID: u8> {
    hash: u64,
    key: queue::Key<'d, ID>,
}

#[derive(Clone, Copy)]
struct Seek<'a, 'c, 'b, 'd, const EITHER: bool> {
    values: &'c Values<'b, 'd>,
    name: short::Short<'a>,
    hash: u64,
}

#[derive(Clone, Copy)]
struct Same<'d, const ID: u8> {
    key: queue::Key<'d, ID>,
    hash: u64,
}

impl<const ID: u8> keyed::Cell for Name<'_, ID> {
    fn home(&self) -> u64 {
        self.hash
    }
}

impl<'d, const ID: u8, const EITHER: bool> keyed::Probe<Name<'d, ID>>
    for Seek<'_, '_, '_, 'd, EITHER>
{
    fn hash(self) -> u64 {
        self.hash
    }

    fn same<'i>(self, item: &'i Name<'d, ID>) -> Option<&'i Name<'d, ID>> {
        if item.hash != self.hash {
            return None;
        }
        let entry = self.values.entry(item.key.into_parts().0.parts())?;
        let queue = entry.get();
        let found = short::Short::from(queue.server_name()) == self.name
            || (EITHER && short::Short::from(queue.user_name()) == self.name);
        found.then_some(item)
    }
}

impl<'d, const ID: u8> keyed::Key<Name<'d, ID>> for Seek<'_, '_, '_, 'd, false> {
    type Rest = queue::Key<'d, ID>;

    fn make(self, key: Self::Rest) -> Name<'d, ID> {
        Name {
            hash: self.hash,
            key,
        }
    }
}

impl<'d, const ID: u8> keyed::Probe<Name<'d, ID>> for Same<'d, ID> {
    fn hash(self) -> u64 {
        self.hash
    }

    fn same<'i>(self, item: &'i Name<'d, ID>) -> Option<&'i Name<'d, ID>> {
        (item.key == self.key).then_some(item)
    }
}

pub(crate) struct QueueStore<'c, 'd, const ID: u8> {
    names: Cells<Box<[Option<Name<'d, ID>>]>>,
    rows: Box<[Option<queue::Key<'d, ID>>]>,
    pub(in crate::protocol::topology) owner: Owner<'d, ID>,
    scope: marker::PhantomData<fn(&'c ()) -> &'c ()>,
}

pub(in crate::protocol::topology) struct Unindexed<'c, 'b, 'd, const ID: u8> {
    record: Record<'c, 'b, 'd>,
    owner: Owner<'d, ID>,
    scope: marker::PhantomData<fn(&'c ()) -> &'c ()>,
}

impl<'b, 'd, const ID: u8> Unindexed<'_, 'b, 'd, ID> {
    pub(in crate::protocol::topology) fn key(&self) -> queue::Key<'d, ID> {
        queue::Key::from_parts(self.record.key(), self.owner)
    }

    pub(in crate::protocol::topology) fn value_mut(&mut self) -> &mut queue::Declare<'b, 'd> {
        self.record.get_mut()
    }

    pub(in crate::protocol::topology) fn discard(self) {
        self.record.discard();
    }
}

impl<'c, 'd, const ID: u8> QueueStore<'c, 'd, ID> {
    pub(in crate::protocol::topology) fn try_new(
        set: Set,
        owner: Owner<'d, ID>,
        _: &permits::Registry<'c, 'd>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            names: Cells::try_new(set.index)?,
            rows: alloc::Global.try_repeat(set.slots.get(), None)?,
            owner,
            scope: marker::PhantomData,
        })
    }

    pub(in crate::protocol::topology) fn row(&self, index: usize) -> Option<queue::Key<'d, ID>> {
        *self.rows.get(index)?
    }

    pub(in crate::protocol::topology) fn key<'b>(
        &self,
        values: &'c slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>,
        name: short::Short<'_>,
    ) -> Option<queue::Key<'d, ID>> {
        self.key_at(values, name, Fingerprint::of(name.value().as_bytes()).get())
    }

    pub(in crate::protocol::topology) fn key_at<'b>(
        &self,
        values: &'c slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>,
        name: short::Short<'_>,
        hash: u64,
    ) -> Option<queue::Key<'d, ID>> {
        let seek = Seek::<true> { values, name, hash };
        Some(self.names.get(seek)?.key)
    }

    pub(in crate::protocol::topology) fn insert<'b>(
        &mut self,
        values: &'c slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>,
        hold: QueueHold<'c, 'b, 'd, ID>,
        value: queue::Declare<'b, 'd>,
    ) -> queue::Key<'d, ID> {
        let seek = Seek::<false> {
            values,
            name: value.server_name().into(),
            hash: value.hash(),
        };
        let place = match self.names.entry(seek) {
            Entry::Occupied(found) => return found.get().key,
            Entry::Vacant(place) => place,
        };
        let entry = hold.entry.reserve();
        let key = queue::Key::from_parts(entry.key(), hold.owner);
        place.insert(key);
        entry.occupy(value);
        if let Some(row) = self.rows.get_mut(key.into_parts().0.index() as usize) {
            *row = Some(key);
        }
        key
    }

    pub(in crate::protocol::topology) fn index<'b>(
        &mut self,
        entry: Unindexed<'c, 'b, 'd, ID>,
        hash: u64,
    ) -> Record<'c, 'b, 'd> {
        let key = entry.key();
        let Unindexed { record, .. } = entry;
        self.names.bind(Name { hash, key });
        record
    }

    pub(in crate::protocol::topology) fn detach<'b>(
        &mut self,
        record: Record<'c, 'b, 'd>,
        hash: u64,
    ) -> Unindexed<'c, 'b, 'd, ID> {
        let key = queue::Key::from_parts(record.key(), self.owner);
        if let Some(entry) = self.names.occupied(Same { key, hash }) {
            entry.clear();
        }
        Unindexed {
            record,
            owner: self.owner,
            scope: self.scope,
        }
    }

    pub(in crate::protocol::topology) fn reserve<'b>(
        &self,
        values: &'c slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>,
    ) -> Result<QueueHold<'c, 'b, 'd, ID>, failure::Error> {
        let Ok(entry) = slab::raw::Vacant::try_from(values) else {
            return Err(failure::Error::Capacity(wire::Capacity::TopologyMetadata));
        };
        Ok(QueueHold {
            entry,
            owner: self.owner,
            scope: self.scope,
        })
    }
}
