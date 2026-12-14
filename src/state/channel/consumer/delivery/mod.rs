use std::mem;

use o3::alloc;
use o3::base::cell::region;
use o3::depot::arena::linked::{self, fifo};
use o3::depot::capacity;

use crate::service::content::pending::Lease;
use crate::state::channel::Freed;

mod next;

pub(crate) use next::Next;

pub(crate) enum Route<'r, 'c, 'b, 'd> {
    Queue(linked::raw::Claim<'r, 'b, Lease<'c, 'b, 'd>>),
    Discard,
}

#[repr(transparent)]
pub(crate) struct Store<'c, 'b, 'd>(linked::raw::Scope<'b, Lease<'c, 'b, 'd>>);

impl<'c, 'b, 'd> Store<'c, 'b, 'd> {
    pub(crate) fn try_new(
        capacity: capacity::Count,
        seed: region::Seed<'b>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self(linked::raw::Scope::try_new(capacity.get(), seed)?))
    }

    pub(crate) fn vacant(&self) -> Option<linked::raw::Claim<'_, 'b, Lease<'c, 'b, 'd>>> {
        self.0.vacant()
    }

    pub(super) fn pop(
        &self,
        queue: &mut fifo::Fifo<region::Identity<'b>>,
    ) -> (Option<Lease<'c, 'b, 'd>>, Freed) {
        let was_full = self.0.available() == 0;
        Freed::popped(was_full, self.0.queue(queue).pop_front())
    }

    pub(super) fn drain(&self, queue: &mut fifo::Fifo<region::Identity<'b>>) -> Freed {
        let was_full = self.0.available() == 0;
        Freed::drain(was_full, self.0.queue(queue))
    }
}

const _: () = {
    assert!(mem::size_of::<Store<'_, '_, '_>>() == 3 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<linked::raw::Claim<'_, '_, Lease<'_, '_, '_>>>()
            == 2 * mem::size_of::<usize>()
    );
};
