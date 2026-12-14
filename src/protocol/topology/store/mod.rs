use std::{marker, mem};

use o3::base::cell::region;

use crate::protocol::topology::Table;
use crate::protocol::topology::records::{exchange, queue};

mod sealed;
pub(in crate::protocol::topology) use sealed::queues::Unindexed;
pub(crate) use sealed::queues::{QueueHold, QueueStore};
pub(crate) use sealed::{Binding, Dense, Row};

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct Owner<'d, const ID: u8> {
    route: marker::PhantomData<region::Identity<'d, ID>>,
}

impl<const ID: u8> Owner<'_, ID> {
    pub(in crate::protocol::topology) const fn new() -> Self {
        Self {
            route: marker::PhantomData,
        }
    }
}

pub(crate) struct Leaves<'c> {
    pub(crate) named: region::Seed<'c, ((), ())>,
    pub(crate) bound: region::Seed<'c, ((), ((),))>,
    pub(crate) linked: region::Seed<'c, ((), (((),),))>,
}

pub(crate) enum Upsert<K, H> {
    Existing(K),
    Vacant(H),
}

pub(crate) trait Release<'c, 'd, const ID: u8> {
    fn release(self, table: &mut Table<'c, 'd, ID>);
}

impl<'c, 'd, const ID: u8> Release<'c, 'd, ID> for Binding<'c, exchange::Declare<'d>> {
    fn release(self, table: &mut Table<'c, 'd, ID>) {
        table.exchanges.refund(self);
    }
}

impl<'c, 'd, const ID: u8> Release<'c, 'd, ID> for Binding<'c, queue::Bind<'d, ID>> {
    fn release(self, table: &mut Table<'c, 'd, ID>) {
        table.bindings.queues.refund(self);
    }
}

impl<'c, 'd, const ID: u8> Release<'c, 'd, ID> for Binding<'c, exchange::Bind<'d>> {
    fn release(self, table: &mut Table<'c, 'd, ID>) {
        table.bindings.exchanges.refund(self);
    }
}

const _: () = {
    assert!(mem::size_of::<Owner<'_, 0>>() == 0);
    assert!(mem::size_of::<QueueHold<'_, '_, '_, 0>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Binding<'_, exchange::Declare<'_>>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Binding<'_, queue::Bind<'_, 0>>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Binding<'_, exchange::Bind<'_>>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Unindexed<'_, '_, '_, 0>>() == 2 * mem::size_of::<usize>());
};
