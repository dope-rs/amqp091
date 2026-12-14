use std::num;

use crate::failure::{self, wire::Capacity};
use crate::service::{Coord, cancel::Ticket};
use crate::state::channel::cancel::lanes;
use crate::state::channels;

pub(crate) struct Flight {
    last: Option<Key>,
    active: Option<Key>,
}

pub(crate) struct Idle<'a>(&'a mut Flight);

pub(crate) struct Active<'a> {
    active: &'a mut Option<Key>,
}

#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Key(num::NonZero<u64>);

impl Key {
    const FIRST: Self = Self(num::NonZero::<u64>::MIN);

    pub(crate) const fn new(raw: num::NonZero<u64>) -> Self {
        Self(raw)
    }

    fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

pub(crate) trait Reply<'o, 'd: 'o, const ID: u8> {
    fn ticket(&self) -> Option<&Ticket<'o, 'd, lanes::Confirm, ID>>;
}

impl<'o, 'd: 'o, const ID: u8> Reply<'o, 'd, ID> for () {
    fn ticket(&self) -> Option<&Ticket<'o, 'd, lanes::Confirm, ID>> {
        None
    }
}

impl<'o, 'd: 'o, const ID: u8> Reply<'o, 'd, ID> for Ticket<'o, 'd, lanes::Confirm, ID> {
    fn ticket(&self) -> Option<&Self> {
        Some(self)
    }
}

impl Idle<'_> {
    pub(crate) fn try_start<'o, 'd: 'o, const ID: u8>(
        self,
        owner: &'o Coord<'d, ID>,
        index: channels::Index<'_, ID>,
        lease: channels::Lease<'d, ID>,
        reply: &impl Reply<'o, 'd, ID>,
    ) -> Result<Ticket<'o, 'd, lanes::Publish, ID>, failure::Error> {
        let next = match self.0.last {
            Some(last) => last.next(),
            None => Some(Key::FIRST),
        };
        let result = match next {
            Some(key) => Ticket::try_new(
                owner,
                index,
                lease,
                lanes::Slot::<lanes::Publish>::ZERO,
                key,
            )
            .map_err(failure::Error::Cancellation),
            None => Err(failure::Error::Capacity(Capacity::PublishGeneration)),
        };
        match result {
            Ok(ticket) => {
                self.0.last = Some(ticket.identity());
                self.0.active = Some(ticket.identity());
                Ok(ticket)
            }
            Err(error) => {
                if let Some(ack) = reply.ticket() {
                    ack.complete();
                }
                Err(error)
            }
        }
    }
}

impl Active<'_> {
    pub(crate) fn finish(self) {
        *self.active = None;
    }
}

impl Flight {
    pub(crate) const fn new() -> Self {
        Self {
            last: None,
            active: None,
        }
    }

    pub(crate) fn idle(&mut self) -> Option<Idle<'_>> {
        self.active.is_none().then_some(Idle(self))
    }

    pub(crate) fn get(&mut self, key: Key) -> Option<Active<'_>> {
        if self.active != Some(key) {
            return None;
        }
        Some(Active {
            active: &mut self.active,
        })
    }

    pub(crate) const fn is_active(&self) -> bool {
        self.active.is_some()
    }

    pub(crate) fn retire_epoch(&mut self) {
        self.active = None;
    }
}

const _: () = {
    use std::mem;

    assert!(mem::size_of::<Key>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Key>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Flight>() == 2 * mem::size_of::<u64>());
    assert!(mem::size_of::<Active<'_>>() == mem::size_of::<usize>());
};

impl From<Key> for num::NonZero<u64> {
    fn from(value: Key) -> Self {
        value.0
    }
}
