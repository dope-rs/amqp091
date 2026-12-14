use std::num;

use crate::failure::{self};
use crate::protocol::topology::records::consumer::Record;
use crate::protocol::wire::text::short;
use crate::state::channel::consumer::access::{Fault, Fresh, Named};
use crate::state::channel::consumer::replay;
use crate::state::channel::methods::flight::Flight;
use o3::depot::arena::slab::key;
use o3::depot::map::{
    self,
    keyed::{self, linked, pool, pool::Owner as _},
};
use o3::depot::queue::links;

use crate::failure::wire;
use crate::failure::wire::turn;
use crate::failure::wire::turn::Consumer;
use crate::state::channel::consumer::delivery::{Route, Store};
use crate::state::channel::consumer::storage::slot::{ByTag, Slot};
use crate::state::channel::{self, consumer};

type Rows<'b, 'd, const ID: u8> =
    keyed::Slab<Slot<'b, 'd, ID>, consumer::Tag, { u32::MAX }, false, ()>;

type Cells = Box<[Option<linked::Link>]>;

type Held<'a, 'b, 'd, const ID: u8, const LISTED: bool = true> =
    pool::Held<'a, linked::Table<Rows<'b, 'd, ID>, Cells>, LISTED>;

pub(crate) struct Registry<'b, 'd, const ID: u8> {
    pub(in crate::state::channel::consumer) table: linked::Table<Rows<'b, 'd, ID>, Cells>,
}

pub(crate) struct Lodged<'a, 'b, 'd, const ID: u8> {
    pool: &'a Rows<'b, 'd, ID>,
}

pub(in crate::state::channel::consumer) struct Live<'a, 'b, 'd, const ID: u8>(
    map::Entry<Held<'a, 'b, 'd, ID>, (Held<'a, 'b, 'd, ID, false>, ())>,
);

pub(in crate::state::channel::consumer) struct Reserved<'a, 'b, 'd, const ID: u8> {
    stay: linked::Stay<'a, Rows<'b, 'd, ID>, Cells>,
}

impl<'a, 'b, 'd, const ID: u8> Lodged<'a, 'b, 'd, ID> {
    pub(in crate::state::channel::consumer) fn slots(
        &self,
        from: u32,
    ) -> impl Iterator<Item = num::NonZero<u32>> + use<'b, 'd, ID> {
        let end = self.pool.rows().capacity() as u32;
        links::Index::positions(from..end).map(links::Index::position)
    }

    pub(in crate::state::channel::consumer) fn peek(
        &self,
        slot: num::NonZero<u32>,
    ) -> Option<(consumer::Key, &'a Slot<'b, 'd, ID>)> {
        let row = match pool::Pool::lodged(self.pool, slot)? {
            map::Entry::Occupied(row) => row,
            map::Entry::Vacant((row, ())) => row,
        };
        Some((consumer::Key::from_raw(row.key()), row.get()))
    }

    pub(in crate::state::channel::consumer) fn actual(
        &self,
        key: consumer::Key,
    ) -> Option<consumer::Key> {
        let slot = <Rows<'b, 'd, ID> as pool::Handled>::slot(key.raw())?;
        Some(self.peek(slot)?.0)
    }

    pub(in crate::state::channel::consumer) fn get(
        &self,
        key: consumer::Key,
    ) -> Option<&'a Slot<'b, 'd, ID>> {
        Some(match pool::Lodger::found(self.pool, key.raw())? {
            map::Entry::Occupied(row) => row.get(),
            map::Entry::Vacant((row, ())) => row.get(),
        })
    }

    pub(crate) fn cancel_key(&self, id: num::NonZero<u64>) -> Option<consumer::Key> {
        let key = key::Handle::from_parts(key::Parts::from_raw(id)?);
        pool::Lodger::found(self.pool, key)?;
        Some(consumer::Key::from_raw(key))
    }
}

impl<'a, 'b, 'd, const ID: u8> Live<'a, 'b, 'd, ID> {
    pub(in crate::state::channel::consumer) fn get(&self) -> &Slot<'b, 'd, ID> {
        match &self.0 {
            map::Entry::Occupied(held) => held.get(),
            map::Entry::Vacant((loose, ())) => loose.get(),
        }
    }

    pub(in crate::state::channel::consumer) fn get_mut(&mut self) -> &mut Slot<'b, 'd, ID> {
        match &mut self.0 {
            map::Entry::Occupied(held) => held.get_mut(),
            map::Entry::Vacant((loose, ())) => loose.get_mut(),
        }
    }

    pub(in crate::state::channel::consumer) const fn is_indexed(&self) -> bool {
        matches!(self.0, map::Entry::Occupied(_))
    }

    pub(in crate::state::channel::consumer) fn unindex(self) -> Self {
        match self.0 {
            map::Entry::Occupied(held) => Self(map::Entry::Vacant((held.unlink(()), ()))),
            map::Entry::Vacant(_) => self,
        }
    }

    pub(in crate::state::channel::consumer) fn discard(self) {
        match self.0 {
            map::Entry::Occupied(held) => held.discard(),
            map::Entry::Vacant((loose, ())) => loose.discard(),
        }
    }
}

impl<'a, 'b, 'd, const ID: u8> Reserved<'a, 'b, 'd, ID> {
    pub(in crate::state::channel::consumer) fn get(&self) -> &Slot<'b, 'd, ID> {
        self.stay.get()
    }

    pub(in crate::state::channel::consumer) fn get_mut(&mut self) -> &mut Slot<'b, 'd, ID> {
        self.stay.get_mut()
    }

    pub(in crate::state::channel::consumer) fn commit(self) -> &'a mut Slot<'b, 'd, ID> {
        self.stay.link().detach()
    }
}

impl<'b, 'd, const ID: u8> Registry<'b, 'd, ID> {
    pub(crate) fn rows(&self) -> Lodged<'_, 'b, 'd, ID> {
        Lodged {
            pool: self.table.pool(),
        }
    }

    pub(in crate::state::channel::consumer) fn live(
        &mut self,
        key: consumer::Key,
    ) -> Option<Live<'_, 'b, 'd, ID>> {
        pool::Sight::found(&mut self.table, key.raw()).map(Live)
    }

    pub(in crate::state::channel::consumer) fn live_at(
        &mut self,
        slot: num::NonZero<u32>,
    ) -> Option<Live<'_, 'b, 'd, ID>> {
        pool::Sight::lodged(&mut self.table, slot).map(Live)
    }

    pub(in crate::state::channel::consumer) fn find(
        &mut self,
        tag: &str,
    ) -> Option<Live<'_, 'b, 'd, ID>> {
        Some(Live(map::Entry::Occupied(self.table.find(ByTag::of(tag))?)))
    }

    pub(crate) fn drain(&mut self, values: &Store<'_, 'b, 'd>) -> channel::Freed {
        let mut freed = channel::Freed::Available;
        for slot in self.rows().slots(0) {
            if let Some(mut entry) = self.live_at(slot) {
                freed = freed.merge(values.drain(&mut entry.get_mut().queue));
            }
        }
        freed
    }

    pub(crate) fn reserve<'r, 'c>(
        &mut self,
        tag: &str,
        values: &'r Store<'c, 'b, 'd>,
    ) -> Option<Route<'r, 'c, 'b, 'd>> {
        let Some(slot) = self.table.get(ByTag::of(tag)) else {
            return Some(Route::Discard);
        };
        if !matches!(slot.status, Consumer::Active | Consumer::Untracked) {
            return Some(Route::Discard);
        }
        values.vacant().map(Route::Queue)
    }

    fn try_entry(
        &mut self,
        key: consumer::Key,
        step: turn::Step,
    ) -> Result<Live<'_, 'b, 'd, ID>, wire::Fault> {
        let actual = if let Some(slot) = <Rows<'b, 'd, ID> as pool::Handled>::slot(key.raw())
            && let Some(entry) = self.live_at(slot)
        {
            let found = match &entry.0 {
                map::Entry::Occupied(held) => held.key(),
                map::Entry::Vacant((held, ())) => held.key(),
            };
            if found.generation() == key.raw().generation() {
                return Ok(entry);
            }
            Some(found.parts().into_raw())
        } else {
            None
        };
        Err(wire::Fault::ConsumerKey {
            expected: Some(num::NonZero::from(key)),
            actual,
            step,
        })
    }

    #[must_use = "consumer retirement can free a blocked route"]
    pub(crate) fn retire<'c>(
        &mut self,
        key: consumer::Key,
        store: &Store<'c, 'b, 'd>,
        flight: &Flight<'c, 'b, 'd, ID>,
    ) -> Option<channel::Freed> {
        let mut entry = self.live(key)?;
        let freed = if entry.is_indexed() {
            if !matches!(
                entry.get().status,
                Consumer::Active | Consumer::Untracked | Consumer::Replaying
            ) {
                return None;
            }
            entry = entry.unindex();
            store.drain(&mut entry.get_mut().queue)
        } else {
            if entry.get().status != Consumer::Canceled || !flight.is_replay(key) {
                return None;
            }
            channel::Freed::Available
        };
        let slot = entry.get_mut();
        slot.status = Consumer::Retiring;
        slot.waker.clear();
        Some(freed)
    }

    pub(crate) fn insert(
        &mut self,
        spec: Record<'b, 'd, ID>,
    ) -> Result<consumer::Key, failure::Error> {
        let tag = spec.tag();
        if !tag.is_empty()
            && let Some(found) = self.table.occupied(ByTag::of(tag.value()))
        {
            return Err(failure::Error::Protocol(wire::Fault::ConsumerKey {
                expected: None,
                actual: Some(num::NonZero::from(consumer::Key::from_raw(found.key()))),
                step: turn::Step::Pending,
            }));
        }
        let Some(spare) = self.table.spare() else {
            return Err(failure::Error::Capacity(wire::Capacity::Consumer));
        };
        Ok(consumer::Key::from_raw(
            spare.park(Slot::pending(spec), ()).key(),
        ))
    }

    pub(crate) fn named(
        &mut self,
        key: consumer::Key,
        tag: short::Short<'_>,
    ) -> Result<Named<'_, 'b, 'd, ID>, Fault<'b, 'd>> {
        Ok(Named {
            entry: self.try_reserve::<false>(key, ByTag::of(tag.value()))?,
        })
    }

    pub(crate) fn fresh<'n>(
        &mut self,
        key: consumer::Key,
        tag: short::Short<'n>,
    ) -> Result<Fresh<'_, 'b, 'd, 'n, ID>, Fault<'b, 'd>> {
        let seek = ByTag::of(tag.value());
        Ok(Fresh {
            entry: self.try_reserve::<true>(key, seek)?,
            name: tag,
            hash: seek.hash,
        })
    }

    fn try_reserve<const FRESH: bool>(
        &mut self,
        key: consumer::Key,
        seek: ByTag<'_>,
    ) -> Result<Reserved<'_, 'b, 'd, ID>, Fault<'b, 'd>> {
        let indexed = wire::Fault::ConsumerIndex {
            consumer: num::NonZero::from(key),
            expected: turn::Index::Staged,
            actual: turn::Index::Indexed,
        };
        let entry = self
            .try_entry(key, turn::Step::Pending)
            .map_err(Fault::Protocol)?;
        let slot = entry.get();
        if slot.status != Consumer::Pending {
            return Err(Fault::Protocol(wire::Fault::ConsumerPhase {
                consumer: num::NonZero::from(key),
                expected: turn::Consumer::Pending,
                actual: slot.status,
            }));
        }
        if !FRESH && slot.spec.tag().value() != seek.tag {
            return Err(
                consumer::Mismatch::Tag(slot.spec.try_tag().map_err(Fault::Retain)?).into(),
            );
        }
        let loose = match entry.0 {
            map::Entry::Vacant((loose, ())) => loose,
            map::Entry::Occupied(_) => return Err(Fault::Protocol(indexed)),
        };
        match loose.entry(seek) {
            map::Entry::Vacant(stay) => Ok(Reserved { stay }),
            map::Entry::Occupied(found) => Err(Fault::Mismatch(consumer::Mismatch::Collision(
                turn::Clash::new(key, consumer::Key::from_raw(found.key())),
            ))),
        }
    }

    pub(crate) fn begin_replay(
        &mut self,
        token: consumer::Key,
    ) -> Result<consumer::Key, failure::Error> {
        let id = num::NonZero::from(token);
        let mut entry = self
            .try_entry(token, turn::Step::Replay)
            .map_err(failure::Error::Protocol)?;
        if !entry.is_indexed() {
            return Err(failure::Error::Protocol(wire::Fault::ConsumerIndex {
                consumer: id,
                expected: turn::Index::Indexed,
                actual: turn::Index::Staged,
            }));
        }
        if entry.get().status != Consumer::Recovering {
            return Err(failure::Error::Protocol(wire::Fault::ConsumerPhase {
                consumer: id,
                expected: turn::Consumer::Recovering,
                actual: entry.get().status,
            }));
        }
        entry.get_mut().status = Consumer::Replaying;
        Ok(token)
    }

    pub(crate) fn finish(
        &mut self,
        key: consumer::Key,
        tag: short::Short<'_>,
    ) -> Result<replay::Completion<'b, 'd>, Fault<'b, 'd>> {
        let mut entry = self
            .try_entry(key, turn::Step::Replay)
            .map_err(Fault::Protocol)?;
        if entry.get().tag().value() != tag.value() {
            return Err(consumer::Mismatch::Tag(
                entry.get().spec.try_tag().map_err(Fault::Retain)?,
            )
            .into());
        }
        match entry.get().status {
            Consumer::Replaying => {
                entry.get_mut().status = Consumer::Active;
                Ok(replay::Completion::Active)
            }
            Consumer::Retiring => Ok(replay::Completion::Retiring),
            Consumer::Canceled => Ok(replay::Completion::Canceled(
                entry.get().spec.try_tag().map_err(Fault::Retain)?,
            )),
            Consumer::Pending | Consumer::Active | Consumer::Untracked | Consumer::Recovering => {
                Err(Fault::Protocol(wire::Fault::ConsumerPhase {
                    consumer: num::NonZero::from(key),
                    expected: turn::Consumer::Replaying,
                    actual: entry.get().status,
                }))
            }
        }
    }
}
