use std::mem;

use dope::core::driver::schedule::ready::wake::{self, queue, table};
use o3::base::cell::region;
use o3::depot::arena::linked::{self, fifo::Fifo};
use o3::depot::{
    capacity,
    queue::resident::{self, fifo},
};

use crate::adapter::channel::Returned;
use crate::state::channel::{Freed, Phase};

mod next;
pub(crate) use next::Next;

type Path = region::Rank<3, ()>;

pub(crate) struct Store<'c, 'b, 'd> {
    nodes: linked::raw::Scope<'c, Returned<'c, 'b, 'd>, Path>,
    wakes: table::Scoped<'c, 'd>,
}

#[repr(transparent)]
pub(crate) struct Vacant<'r, 'c, 'b, 'd>(linked::raw::Claim<'r, 'c, Returned<'c, 'b, 'd>, Path>);

impl<'c, 'b, 'd> Store<'c, 'b, 'd> {
    pub(crate) fn try_new(
        capacity: capacity::Count,
        lanes: &queue::Queue<'d, fifo::Scope<'c>>,
        seed: region::Seed<'c, Path>,
    ) -> Result<Self, resident::Error> {
        Ok(Self {
            nodes: linked::raw::Scope::try_new(capacity.get(), seed)?,
            wakes: lanes.try_table()?,
        })
    }

    pub(crate) fn vacant(&self) -> Option<Vacant<'_, 'c, 'b, 'd>> {
        self.nodes.vacant().map(Vacant)
    }

    pub(crate) fn drain(&self, queue: &mut Queue<'c>) -> Freed {
        let was_full = self.nodes.available() == 0;
        Freed::drain(was_full, self.nodes.queue(&mut queue.items))
    }
}

impl<'c, 'b, 'd> Vacant<'_, 'c, 'b, 'd> {
    pub(crate) fn publish(
        self,
        returned: Returned<'c, 'b, 'd>,
        queue: &mut Queue<'c>,
        store: &Store<'c, 'b, 'd>,
    ) {
        self.0.publish(returned, &mut queue.items);
        queue.wake(store);
    }
}

pub(crate) struct Queue<'c> {
    items: Fifo<region::Identity<'c, 0, Path>>,
    slot: fifo::Compact<'c>,
}

impl<'c> Queue<'c> {
    pub(super) fn new(slot: fifo::Compact<'c>) -> Self {
        Self {
            items: Fifo::new(),
            slot,
        }
    }

    pub(crate) fn next<'r, 'b, 'd>(
        &mut self,
        phase: Phase,
        wait: &mut Option<table::Registration<'r, 'd>>,
        wake: wake::Address<'d>,
        store: &'r Store<'c, 'b, 'd>,
    ) -> Result<Next<'c, 'b, 'd>, table::Error> {
        if phase != Phase::Open {
            return Ok(Next::Closed);
        }
        store.wakes.slot(self.slot).try_keep(wait, &wake)?;
        let full = store.nodes.available() == 0;
        let (returned, freed) = Freed::popped(full, store.nodes.queue(&mut self.items).pop_front());
        Ok(match returned {
            Some(returned) => Next::Item { returned, freed },
            None => Next::Pending,
        })
    }

    pub(crate) fn wake(&mut self, store: &Store<'c, '_, '_>) {
        store.wakes.slot(self.slot).wake();
    }
}

const _: () = {
    assert!(mem::size_of::<Queue<'_>>() == 4 * mem::size_of::<u32>());
    assert!(
        mem::size_of::<Store<'_, '_, '_>>()
            == mem::size_of::<linked::raw::Scope<'_, Returned<'_, '_, '_>, Path>>()
                + mem::size_of::<table::Scoped<'_, '_>>()
    );
    assert!(mem::size_of::<Vacant<'_, '_, '_, '_>>() == 2 * mem::size_of::<usize>());
};
