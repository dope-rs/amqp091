use std::{marker, mem, num::NonZero};

use dope::core::driver::schedule::ready::wake::{self, store};
use o3::alloc::{self, array};
use o3::depot::capacity;

use crate::failure::{
    self, terminal,
    wire::{Capacity, Fault},
};
use crate::protocol::Confirmation;
use crate::service::{Coord, cancel::Ticket};
use crate::state::channel::cancel::lanes;
use crate::state::channel::publish::streams;
use crate::state::channels;

pub enum Reap {
    Stale,
    Applied,
}

#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Key<'d> {
    raw: NonZero<u64>,
    brand: marker::PhantomData<&'d mut &'d ()>,
}

impl Key<'_> {
    const fn new(raw: NonZero<u64>) -> Self {
        Self {
            raw,
            brand: marker::PhantomData,
        }
    }
}

impl From<Key<'_>> for NonZero<u64> {
    fn from(value: Key<'_>) -> Self {
        value.raw
    }
}

type Reply<'c, 'b, 'd> = Result<Confirmation, terminal::Outcome<'c, 'b, 'd>>;

pub struct Pending<'d> {
    cancelled: bool,
    wake: store::Slot<'d>,
}

enum Row<'c, 'b, 'd> {
    Queue(Option<(Key<'d>, Pending<'d>)>),
    Parked(Key<'d>, Reply<'c, 'b, 'd>),
}

impl alloc::Blank for Row<'_, '_, '_> {
    const BLANK: Self = Self::Queue(None);
}

impl<'c, 'b, 'd> Row<'c, 'b, 'd> {
    fn settle(&mut self, used: &mut u32, out: Result<Confirmation, &terminal::Lease<'c, 'b, 'd>>) {
        let Self::Queue(Some((key, item))) = self else {
            return;
        };
        if item.cancelled {
            *self = Self::Queue(None);
            *used -= 1;
            return;
        }
        let wake = mem::replace(&mut item.wake, store::Slot::empty());
        *self = Self::Parked(*key, out.map_err(terminal::Outcome::retain));
        wake.wake_once();
    }
}

#[derive(Default)]
struct Sequence {
    raw: u64,
    tag: u64,
}

pub struct Ledger<'c, 'b, 'd> {
    issued: Sequence,
    settled: u64,
    slots: array::raw::Block<Row<'c, 'b, 'd>, capacity::Count, u32>,
}

pub enum Found<'a, 'c, 'b, 'd> {
    Pending(&'a mut Pending<'d>),
    Ready(Reply<'c, 'b, 'd>),
}

pub struct Vacancy<'a, 'd> {
    issued: &'a mut Sequence,
    used: &'a mut u32,
    slot: &'a mut Option<(Key<'d>, Pending<'d>)>,
    offset: u32,
    key: Key<'d>,
    tag: NonZero<u64>,
}

impl<'d> Vacancy<'_, 'd> {
    pub(crate) fn try_publish<'o, const ID: u8>(
        self,
        flight: streams::Idle<'_>,
        owner: &'o Coord<'d, ID>,
        index: channels::Index<'_, ID>,
        lease: channels::Lease<'d, ID>,
    ) -> Result<
        (
            Ticket<'o, 'd, lanes::Publish, ID>,
            Ticket<'o, 'd, lanes::Confirm, ID>,
        ),
        failure::Error,
    > {
        let slot = lanes::Slot::new(self.offset);
        let ack = Ticket::try_new(owner, index, lease, slot, self.key)
            .map_err(failure::Error::Cancellation)?;
        let send = flight.try_start(owner, index, lease, &ack)?;
        self.commit();
        Ok((send, ack))
    }

    pub fn commit(self) -> Key<'d> {
        *self.slot = Some((
            self.key,
            Pending {
                cancelled: false,
                wake: store::Slot::empty(),
            },
        ));
        *self.used += 1;
        self.issued.raw = self.key.raw.get();
        self.issued.tag = self.tag.get();
        self.key
    }
}

impl<'c, 'b, 'd> Ledger<'c, 'b, 'd> {
    const TAG_MAX: u64 = i64::MAX as u64;

    pub fn try_new(cap: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            issued: Sequence::default(),
            settled: 0,
            slots: array::raw::Fill::new(array::raw::Block::try_new(cap, 0)?).blank(),
        })
    }

    pub const fn published(&self) -> u64 {
        self.issued.tag
    }

    pub const fn len(&self) -> usize {
        *self.slots.state() as usize
    }

    pub fn vacancy(&mut self) -> Result<Vacancy<'_, 'd>, failure::Error> {
        let max = *self.slots.extent();
        let used = self.len();
        let full = || failure::Error::Capacity(Capacity::PublishConfirm { used, max });
        let cap = max
            .nonzero()
            .filter(|cap| used < cap.get() as usize)
            .ok_or_else(full)?;
        let issued = &mut self.issued;
        let Some(tag) = NonZero::<u64>::MIN
            .checked_add(issued.tag)
            .filter(|n| n.get() <= Self::TAG_MAX)
        else {
            return Err(failure::Error::Capacity(Capacity::DeliveryTag {
                current: issued.tag,
                max: Self::TAG_MAX,
            }));
        };
        let Some(raw) = NonZero::<u64>::MIN.checked_add(issued.raw) else {
            return Err(failure::Error::Capacity(Capacity::ConfirmGeneration {
                current: issued.raw,
                tag: tag.get(),
            }));
        };
        let offset = (issued.raw % u64::from(cap.get())) as u32;
        let (used, rows) = self.slots.parts_mut();
        let slot = match rows.get_mut(offset as usize).ok_or_else(full)? {
            Row::Queue(slot @ None) => slot,
            Row::Queue(Some((held, _))) | Row::Parked(held, _) => {
                return Err(failure::Error::Capacity(Capacity::ConfirmSlot {
                    next: raw.get(),
                    occupied: held.raw.get(),
                    index: offset,
                }));
            }
        };
        Ok(Vacancy {
            issued,
            used,
            slot,
            offset,
            key: Key::new(raw),
            tag,
        })
    }

    fn position(&mut self, raw: NonZero<u64>) -> Option<(&mut u32, &mut Row<'c, 'b, 'd>)> {
        let (used, rows) = self.slots.parts_mut();
        let at = (raw.get() - 1).checked_rem(rows.len() as u64)?;
        Some((used, rows.get_mut(at as usize)?))
    }

    fn window(&mut self, after: u64, end: u64) -> (&mut u32, [&mut [Row<'c, 'b, 'd>]; 2]) {
        let (used, rows) = self.slots.parts_mut();
        let cap = rows.len() as u64;
        let start = after.max(self.issued.raw.saturating_sub(cap));
        let count = end.saturating_sub(start) as usize;
        if count == 0 || *used == 0 {
            return (used, [&mut [], &mut []]);
        }
        let (head, tail) = rows.split_at_mut(start.checked_rem(cap).unwrap_or_default() as usize);
        let first = count.min(tail.len());
        let Some(last) = head.get_mut(..count - first) else {
            unreachable!("window")
        };
        (used, [tail.split_at_mut(first).0, last])
    }

    pub fn take(&mut self, key: Key<'d>) -> Option<Found<'_, 'c, 'b, 'd>> {
        let (used, row) = self.position(key.raw)?;
        if matches!(row, Row::Parked(held, _) if *held == key) {
            return match mem::replace(row, Row::Queue(None)) {
                Row::Parked(_, out) => {
                    *used -= 1;
                    Some(Found::Ready(out))
                }
                _ => None,
            };
        }
        match row {
            Row::Queue(Some((held, item))) if *held == key => Some(Found::Pending(item)),
            _ => None,
        }
    }

    pub(crate) fn poll(
        &mut self,
        key: Key<'d>,
        wake: wake::Address<'d>,
    ) -> Option<Result<Option<Confirmation>, terminal::Outcome<'c, 'b, 'd>>> {
        Some(match self.take(key)? {
            Found::Pending(item) => {
                item.wake.set(wake);
                Ok(None)
            }
            Found::Ready(out) => out.map(Some),
        })
    }

    pub fn reap(&mut self, raw: NonZero<u64>) -> Reap {
        match self.take(Key::new(raw)) {
            Some(Found::Pending(item)) => {
                item.cancelled = true;
                item.wake.clear();
            }
            Some(Found::Ready(_)) => {}
            None => return Reap::Stale,
        }
        Reap::Applied
    }

    pub fn complete(
        &mut self,
        limit: u64,
        tag: u64,
        many: bool,
        out: Confirmation,
    ) -> Result<(), failure::Error> {
        let tag = if many && tag == 0 {
            if limit == 0 {
                return Ok(());
            }
            limit
        } else {
            tag
        };
        let Some(tag) = NonZero::new(tag).filter(|n| n.get() <= limit) else {
            return Err(failure::Error::Protocol(Fault::ConfirmTag {
                tag,
                published: limit,
                multiple: many,
            }));
        };
        let raw = tag.saturating_add(self.issued.raw - self.issued.tag);
        if many {
            let end = raw.get().min(self.issued.raw);
            if end > self.settled {
                let (used, parts) = self.window(self.settled, end);
                for rows in parts {
                    for row in rows {
                        row.settle(used, Ok(out));
                    }
                }
                self.settled = end;
            }
        } else if let Some((used, row)) = self.position(raw)
            && matches!(row, Row::Queue(Some((held, _))) if held.raw == raw)
        {
            row.settle(used, Ok(out));
        }
        Ok(())
    }

    pub fn retire_epoch(&mut self) {
        let (used, parts) = self.window(0, self.issued.raw);
        'parts: for rows in parts {
            for row in rows {
                if !matches!(row, Row::Queue(None)) {
                    *row = Row::Queue(None);
                    *used -= 1;
                    if *used == 0 {
                        break 'parts;
                    }
                }
            }
        }
        self.settled = self.issued.raw;
        self.issued.tag = 0;
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn close(&mut self) {
        let (used, parts) = self.window(self.settled, self.issued.raw);
        for rows in parts {
            for row in rows {
                if let Row::Queue(Some((_, item))) = row {
                    let wake = mem::replace(&mut item.wake, store::Slot::empty());
                    *row = Row::Queue(None);
                    *used -= 1;
                    wake.wake_once();
                }
            }
        }
        self.settled = self.issued.raw;
    }

    pub fn fail_all(&mut self, cause: &terminal::Lease<'c, 'b, 'd>) {
        let (used, parts) = self.window(0, self.issued.raw);
        for rows in parts {
            for row in rows {
                if let Row::Parked(_, Err(old)) = row {
                    old.replace(cause);
                } else {
                    row.settle(used, Err(cause));
                }
            }
        }
        self.settled = self.issued.raw;
    }
}

const _: () = {
    assert!(mem::size_of::<Key<'_>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Key<'_>>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Pending<'_>>() == 3 * mem::size_of::<u64>());
    assert!(mem::size_of::<Reply<'_, '_, '_>>() == 2 * mem::size_of::<u64>());
    assert!(mem::size_of::<Row<'_, '_, '_>>() <= 48);
    assert!(mem::size_of::<Ledger<'_, '_, '_>>() <= 6 * mem::size_of::<u64>());
};
