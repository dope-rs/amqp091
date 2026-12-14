use std::{marker::PhantomData, num::NonZero};

use o3::alloc;
use o3::base::cell::region;
use o3::depot::map::{
    Entry,
    keyed::{self, linked, pool, pool::Owner as _},
};

use crate::failure::wire;
use crate::protocol::topology::plan::Set;

pub(in crate::protocol::topology::store) mod queues;

type Origin<'c, V> = region::Identity<'c, 0, <V as Row>::Leaf>;
type Permit<'c, V> = region::Value<Origin<'c, V>, PhantomData<fn(V) -> V>>;
type Links = Box<[Option<linked::Link>]>;
type Rows<V> = linked::Table<keyed::Dense<V>, Links>;

pub(crate) trait Row: keyed::Cell + Sized {
    type Leaf;
    type Seek<'a>: keyed::Probe<Self>
    where
        Self: 'a;

    fn seek(&self, hash: u64) -> Self::Seek<'_>;
}

pub(crate) struct Dense<'c, V: Row> {
    table: Rows<V>,
    bound: u32,
    token: region::Token<Origin<'c, V>>,
}

#[repr(u8)]
enum Place<'c, V: Row> {
    Existing(NonZero<u32>),
    Vacant(Permit<'c, V>),
}

pub(crate) struct Binding<'c, V: Row> {
    hash: u64,
    entry: Place<'c, V>,
}

impl<'c, V: Row> Dense<'c, V> {
    pub(in crate::protocol::topology) fn try_new(
        set: Set,
        leaf: region::Seed<'c, V::Leaf>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            table: Rows::try_new(set.index)?,
            bound: set.index.capacity().raw(),
            token: leaf.token(),
        })
    }

    pub(in crate::protocol::topology) fn rows(&self) -> &[V] {
        self.table.pool().rows()
    }

    pub(in crate::protocol::topology) fn remove<Q: keyed::Probe<V>>(&mut self, seek: Q) {
        if let Some(row) = self.table.occupied(seek) {
            row.discard();
        }
    }

    pub(in crate::protocol::topology) fn held(
        &mut self,
        slot: NonZero<u32>,
    ) -> Option<pool::Held<'_, Rows<V>>> {
        self.table.held(slot)
    }

    pub(in crate::protocol::topology) fn reserve<Q: keyed::Probe<V>>(
        &mut self,
        seek: Q,
    ) -> Result<Binding<'c, V>, wire::Capacity> {
        let found = self.table.occupied(seek).map(|row| row.slot());
        let entry = match found {
            Some(slot) => Place::Existing(slot),
            None if self.rows().len() == self.bound as usize => {
                return Err(wire::Capacity::TopologyMetadata);
            }
            None => {
                self.bound -= 1;
                Place::Vacant(self.token.bind(PhantomData))
            }
        };
        Ok(Binding {
            hash: seek.hash(),
            entry,
        })
    }

    pub(super) fn refund(&mut self, plan: Binding<'c, V>) {
        if let Place::Vacant(_permit) = plan.entry {
            self.bound += 1;
        }
    }

    pub(in crate::protocol::topology) fn upsert(
        &mut self,
        plan: Binding<'c, V>,
        value: V,
    ) -> Result<(), (V, Binding<'c, V>, wire::Capacity)> {
        let seek = value.seek(plan.hash);
        if let Place::Existing(slot) = plan.entry
            && let Some(mut held) = self.table.held(slot)
            && keyed::Probe::same(seek, held.get()).is_some()
        {
            *held.get_mut() = value;
            return Ok(());
        }
        match self.table.entry(seek) {
            Ok(Entry::Occupied(mut row)) => *row.get_mut() = value,
            Ok(Entry::Vacant(place))
                if matches!(plan.entry, Place::Vacant(_)) || place.slot().get() <= self.bound =>
            {
                place.bare().push(value);
            }
            Ok(Entry::Vacant(_)) | Err(_) => {
                return Err((value, plan, wire::Capacity::TopologyMetadata));
            }
        }
        self.refund(plan);
        Ok(())
    }
}
