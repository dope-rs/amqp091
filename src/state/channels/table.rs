use std::{marker, num, ops::ControlFlow};

use dope::core::driver;
use o3::alloc;
use o3::base::marker::ThreadBound;
use o3::depot::arena::slab::{self, entries::Interior};
use o3::depot::{Bounds, index::bitmap, queue::resident::fifo};

use crate::failure::{self, terminal, wire};
use crate::permits;
use crate::protocol::topology;
use crate::protocol::topology::records::queue;
use crate::service::{Coord, cancel};
use crate::state::channel::cancel::lanes;
use crate::state::channel::{self, change, consumer};
use crate::state::channels::Index;
use crate::state::limits;

#[derive(Clone, Copy)]
pub(crate) struct Plan {
    id_capacity: usize,
    slot_capacity: u32,
    limits: limits::Limits,
    consumers: consumer::Plan,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Error {
    Allocation(alloc::Error),
    Lane(Bounds<usize, num::NonZero<u32>>),
    Index(num::TryFromIntError),
}

impl From<alloc::Error> for Error {
    fn from(error: alloc::Error) -> Self {
        Self::Allocation(error)
    }
}

impl Plan {
    pub(crate) const fn new(
        ids: usize,
        slots: u32,
        limits: limits::Limits,
        spec: consumer::Plan,
    ) -> Self {
        Self {
            id_capacity: ids,
            slot_capacity: slots,
            limits,
            consumers: spec,
        }
    }

    pub(crate) const fn topology(self) -> topology::Plan {
        self.limits.resources.topology
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Lease<'d, const ID: u8> {
    packed: num::NonZero<u64>,
    brand: marker::PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<const ID: u8> Lease<'_, ID> {
    pub(crate) const fn id(self) -> u16 {
        let bytes = self.packed.get().to_le_bytes();
        u16::from_le_bytes([bytes[0], bytes[1]])
    }

    fn mint(id: u16, epoch: Generation) -> Self {
        Self {
            packed: epoch.pack(id),
            brand: marker::PhantomData,
        }
    }
}

pub(crate) struct Slot<'r, 'c, 'b, 'd, const ID: u8> {
    pub(crate) channel: channel::Session<'r, 'c, 'b, 'd, ID>,
    pub(crate) local: topology::Local<'d, ID>,
    pub(crate) lane: fifo::Index<'c>,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Generation(num::NonZero<u64>);

#[repr(C)]
pub(crate) struct Table<'r, 'c, 'b, 'd, const ID: u8> {
    store: bitmap::raw::Table<Lease<'d, ID>, Slot<'r, 'c, 'b, 'd, ID>>,
    generation: Option<Generation>,
    thread: ThreadBound,
}

impl Generation {
    const FIRST: Self = Self(num::NonZero::<u64>::MIN.saturating_add(u16::MAX as u64));

    fn after(current: Option<Self>) -> Result<Self, failure::Error> {
        let Some(current) = current else {
            return Ok(Self::FIRST);
        };
        let next = current
            .0
            .checked_add(Self::FIRST.0.get())
            .ok_or_else(|| failure::Error::Capacity(wire::Capacity::ChannelGeneration))?;
        Ok(Self(next))
    }

    fn pack(self, id: u16) -> num::NonZero<u64> {
        self.0 | u64::from(id)
    }

    pub(crate) fn contains<const ID: u8>(self, lease: Lease<'_, ID>) -> bool {
        num::NonZero::from(lease).get() & !u64::from(u16::MAX) <= self.0.get()
    }
}

impl<'r, 'c, 'b, 'd, const ID: u8> Table<'r, 'c, 'b, 'd, ID> {
    pub(crate) fn at(&mut self, id: u16) -> Option<(Index<'c, ID>, &mut Slot<'r, 'c, 'b, 'd, ID>)> {
        let (position, slot) = self.store.mapped(id)?.parts();
        Some((Index::new(position), slot))
    }

    pub(crate) fn try_slot(
        &mut self,
        key: Lease<'d, ID>,
    ) -> Result<(Index<'c, ID>, &mut Slot<'r, 'c, 'b, 'd, ID>), wire::Fault> {
        let channel = key.id();
        let actual = if let Some(entry) = self.store.mapped(channel) {
            let observed = entry.key();
            if observed == Some(key) {
                let (position, slot) = entry.parts();
                return Ok((Index::new(position), slot));
            }
            observed.map(Into::into)
        } else {
            None
        };
        Err(wire::Fault::ControlRoute {
            channel,
            expected: key.into(),
            actual,
        })
    }

    pub(crate) fn try_new(
        plan: Plan,
        driver: driver::Reference<'d>,
        permits: &permits::Registry<'c, 'd>,
    ) -> Result<Self, Error> {
        let mut build = bitmap::raw::Build::try_new(plan.id_capacity, plan.slot_capacity)?;
        let store = loop {
            let place = match build.next() {
                ControlFlow::Continue(place) => place,
                ControlFlow::Break(store) => break store,
            };
            let lane = permits
                .try_index(usize::from(place.position().get()))
                .map_err(Error::Lane)?;
            let compact = fifo::Compact::try_from(lane).map_err(Error::Index)?;
            build = place.insert(Slot {
                channel: channel::Session::try_new(compact, plan.limits, plan.consumers, driver)?,
                local: topology::Local::new(),
                lane,
            });
        };
        Ok(Self {
            store,
            generation: None,
            thread: ThreadBound::NEW,
        })
    }

    pub(crate) fn acquire<'o, const EXACT: bool>(
        &mut self,
        bound: u16,
        owner: &'o Coord<'d, ID>,
    ) -> Result<cancel::Ticket<'o, 'd, lanes::Reservation, ID>, failure::Error> {
        let capacity = if EXACT {
            self.store.slots()
        } else {
            self.store
                .slots()
                .min(bound)
                .min(self.store.capacity().saturating_sub(1) as u16)
        };
        let vacancy = if EXACT {
            self.store
                .vacant(bound)
                .map_err(|error| failure::Error::Protocol(wire::Fault::ChannelBounds(error)))?
                .ok_or(failure::Error::ChannelInUse(bound))?
        } else {
            let Some(vacancy) = self.store.first() else {
                return Err(failure::Error::ChannelCapacity { capacity });
            };
            if vacancy.id() > bound {
                return Err(failure::Error::ChannelCapacity { capacity });
            }
            vacancy
        };
        let next = Generation::after(self.generation)?;
        let key = Lease::mint(vacancy.id(), next);
        let grant = vacancy
            .place()
            .ok_or(failure::Error::ChannelCapacity { capacity })?;
        let ticket = cancel::Ticket::try_new(
            owner,
            Index::new(grant.position()),
            key,
            lanes::Slot::<lanes::Reservation>::ZERO,
            key,
        )
        .map_err(failure::Error::Cancellation)?;
        grant.insert(key);
        self.generation = Some(next);
        Ok(ticket)
    }

    pub(crate) fn lease(&self, id: u16) -> Option<Lease<'d, ID>> {
        self.store.key(id)
    }

    pub(crate) fn generation(&self) -> Option<Generation> {
        self.generation
    }

    fn find(
        &mut self,
        lease: Lease<'d, ID>,
    ) -> Option<bitmap::raw::Occupied<'_, Lease<'d, ID>, Slot<'r, 'c, 'b, 'd, ID>>> {
        let entry = self.store.mapped(lease.id())?;
        (entry.key() == Some(lease)).then_some(entry)
    }

    pub(crate) fn collect(&mut self, lease: Lease<'d, ID>) {
        let Some(mut entry) = self.find(lease) else {
            return;
        };
        let slot = entry.get_mut();
        if slot.local.is_tracked() || !slot.channel.can_release() {
            return;
        }
        slot.channel.release();
        slot.local.clear();
        entry.vacate();
    }

    pub(crate) fn abandon(
        &mut self,
        graph: &mut topology::Table<'c, 'd, ID>,
        values: &'c slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>,
        lease: Lease<'d, ID>,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> channel::Freed {
        let Some(mut entry) = self.find(lease) else {
            return channel::Freed::Available;
        };
        let slot = entry.get_mut();
        let mut state = topology::State::new(&mut slot.local, graph, values);
        let freed = slot
            .channel
            .change(&mut state, stores, change::Event::ChannelClosed);
        state.clear();
        freed
    }

    pub(crate) fn releasable(
        &self,
        after: Option<Index<'c, ID>>,
    ) -> Option<(Index<'c, ID>, Lease<'d, ID>)> {
        self.active(after)
            .find_map(|(index, lease, slot)| slot.channel.can_release().then_some((index, lease)))
    }

    pub(crate) fn next_tracked(
        &self,
        after: Option<Index<'c, ID>>,
    ) -> Option<(Index<'c, ID>, Lease<'d, ID>)> {
        self.active(after)
            .find_map(|(index, lease, slot)| slot.local.is_tracked().then_some((index, lease)))
    }

    pub(crate) fn tracked_len(&self) -> usize {
        self.active(None)
            .filter(|(_index, _lease, slot)| slot.local.is_tracked())
            .count()
    }

    fn active(
        &self,
        after: Option<Index<'c, ID>>,
    ) -> impl Iterator<Item = (Index<'c, ID>, Lease<'d, ID>, &Slot<'r, 'c, 'b, 'd, ID>)> {
        Index::positions(after, self.store.slots()).filter_map(|position| {
            let (key, slot) = self.store.at(position)?;
            Some((Index::new(position), key, slot))
        })
    }
}

impl<'r, 'c, 'b, 'd, const ID: u8> Table<'r, 'c, 'b, 'd, ID> {
    pub(crate) fn try_get_mut(
        &mut self,
        lease: Lease<'d, ID>,
    ) -> Result<
        (
            &mut channel::Session<'r, 'c, 'b, 'd, ID>,
            &mut topology::Local<'d, ID>,
        ),
        wire::Fault,
    > {
        let (_, slot) = self.try_slot(lease)?;
        Ok((&mut slot.channel, &mut slot.local))
    }

    pub(crate) fn deleted(
        &mut self,
        graph: &mut topology::Table<'c, 'd, ID>,
        values: &'c slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>,
        deletion: &queue::Delete<'d, ID>,
    ) {
        for position in Index::<ID>::positions(None, self.store.slots()) {
            if let Some((_, slot)) = self.store.at_mut(position) {
                let mut topology = topology::State::new(&mut slot.local, graph, values);
                topology.deleted(deletion);
                slot.channel
                    .consumers()
                    .forget_queue(deletion.queue_key(), deletion.name().into());
            }
        }
    }

    pub(crate) fn disconnected(
        &mut self,
        graph: &mut topology::Table<'c, 'd, ID>,
        values: &'c slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>,
        cause: &terminal::Lease<'c, 'b, 'd>,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> channel::Freed {
        let mut freed = channel::Freed::Available;
        for position in Index::<ID>::positions(None, self.store.slots()) {
            if let Some((_, slot)) = self.store.at_mut(position) {
                let mut state = topology::State::new(&mut slot.local, graph, values);
                state.disconnected();
                freed = freed.merge(slot.channel.change(
                    &mut state,
                    stores,
                    change::Event::TransportEnded { cause },
                ));
            }
        }
        freed
    }
}

const _: () = {
    use std::mem;

    assert!(mem::size_of::<Lease<'_, 0>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Lease<'_, 0>>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Table<'_, '_, '_, '_, 0>>() == 5 * mem::size_of::<usize>());
};

impl<const ID: u8> From<Lease<'_, ID>> for num::NonZero<u64> {
    fn from(value: Lease<'_, ID>) -> Self {
        value.packed
    }
}
