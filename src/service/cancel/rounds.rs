use o3::alloc::{self, array};
use o3::base::num::bounded;
use o3::depot::{
    Bounds,
    queue::{
        At,
        round::{self, values},
    },
};
use std::ops;

use crate::service::cancel::Queue;
use crate::state::channel::cancel::lanes;

const KINDS: usize = lanes::Kind::COUNT;

type Entries<T> = values::Values<T, 1, KINDS>;
type Place<'a, T> = values::Snapshot<'a, T, 1, KINDS>;

pub struct Seat<'a, T: Copy> {
    owner: &'a Rounds<T>,
    node: u32,
    offset: u16,
    kind: lanes::Kind,
}

impl<'a, T: Copy> Seat<'a, T> {
    fn slot(&self) -> Option<At<'a, Entries<T>, values::Slot>> {
        let channel = self.owner.channel(self.offset).ok()?;
        channel.try_slot(self.node as usize).ok()
    }

    pub fn get(&self) -> Option<T> {
        self.slot()?.get()
    }

    pub fn take(&self) {
        if let Some(slot) = self.slot() {
            let _ = slot.take();
        }
    }

    pub fn raise(&self, value: T) {
        let (Some(slot), Ok(turn)) = (self.slot(), self.owner.turn(self.offset, self.kind)) else {
            return;
        };
        slot.lane(Rounds::<T>::index(self.kind)).push(value);
        if turn.slot().get().is_none() {
            turn.push(self.offset);
        }
    }
}

pub struct Rounds<T: Copy> {
    channels: array::raw::Block<Entries<T>, usize>,
    ready: Entries<u16>,
}

impl<T: Copy> Rounds<T> {
    pub fn try_new(channels: usize, slots: usize) -> Result<Self, alloc::Error> {
        let turns = channels.checked_mul(KINDS).ok_or(alloc::Error::Overflow)?;
        let mut fill = array::raw::Fill::new(array::raw::Block::try_new(channels, ())?);
        let channels = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let entries = values::Values::try_fixed(slots)?;
                    vacant.insert(entries)
                }
                ops::ControlFlow::Break(block) => break block,
            };
        };
        Ok(Self {
            channels,
            ready: values::Values::try_fixed(turns)?,
        })
    }

    fn index(kind: lanes::Kind) -> bounded::raw::U32<0, { KINDS as u32 - 1 }> {
        bounded::raw::U32::clamp(kind.index())
    }

    fn channel(&self, offset: u16) -> Result<&Entries<T>, round::Bounds> {
        self.channels
            .get(usize::from(offset))
            .ok_or(round::Bounds::Lane(Bounds {
                index: usize::from(offset),
                capacity: self.channels.len(),
            }))
    }

    fn turn(&self, offset: u16, kind: lanes::Kind) -> Result<Place<'_, u16>, round::Bounds> {
        let slot = self
            .ready
            .try_slot(usize::from(offset) * KINDS + kind.index())?;
        Ok(slot.lane(Self::index(kind)))
    }

    pub fn seat(
        &self,
        offset: u16,
        kind: lanes::Kind,
        node: u32,
        value: T,
    ) -> Result<Seat<'_, T>, round::Bounds> {
        let slot = self.channel(offset)?.try_slot(node as usize)?;
        self.turn(offset, kind)?;
        slot.write(value);
        Ok(Seat {
            owner: self,
            node,
            offset,
            kind,
        })
    }

    pub fn lane(&self, offset: u16, kind: lanes::Kind) -> Result<Queue<'_, T>, round::Bounds> {
        Ok(self.channel(offset)?.lane(Self::index(kind)))
    }

    pub fn head(&self, kind: lanes::Kind) -> Option<(Queue<'_, T>, T)> {
        let ready = self.ready.lane(Self::index(kind));
        loop {
            let offset = ready.front()?;
            if let Ok(source) = self.lane(offset, kind)
                && let Some(value) = source.front()
            {
                return Some((source, value));
            }
            let _ = ready.pop_front();
        }
    }

    pub fn next(&self, kind: lanes::Kind) -> Option<T> {
        let (source, _) = self.head(kind)?;
        let value = source.pop_front()?;
        if let Some(offset) = self.ready.lane(Self::index(kind)).pop_front()
            && source.front().is_some()
            && let Ok(turn) = self.turn(offset, kind)
        {
            turn.push(offset);
        }
        Some(value)
    }
}
