use std::{mem, num};

use dope::core::driver::schedule::ready::wake;
use dope::core::driver::{self};
use o3::alloc;
use o3::depot::arena::slab::key;
use o3::depot::capacity;
use o3::depot::queue::indexed::keyed;
pub(crate) use permit::Permit;
pub(crate) use vacant::Vacant;
use wake::{Address, store};

use crate::failure::wire::turn::{Method, Request};
use crate::failure::{self, terminal, wire};
use crate::protocol::wire::text::resident;
use crate::protocol::{self, method};
use crate::service::cancel;
use crate::state::channel::{self, cancel::lanes, consumer};
use crate::state::channels;

mod entries;
pub(crate) mod flight;
mod permit;
mod sealed;
pub(crate) mod send;
pub(crate) mod turn;
mod vacant;
pub(in crate::state::channel) use entries::Outbound;
pub(crate) use sealed::keys::MethodKey;

type Order<'c, 'b, 'd> =
    keyed::Order<entries::Pending<'b, 'd>, entries::Ready<'c, 'b, 'd>, Request>;
type Member<'a, 'c, 'b, 'd> =
    keyed::Member<'a, entries::Pending<'b, 'd>, entries::Ready<'c, 'b, 'd>, Request>;

pub(crate) enum DetachAction {
    None,
    RetireConsumer(consumer::Key),
    CloseAbandonedOpen,
}

pub(crate) struct DetachResult {
    pub action: DetachAction,
    pub control: Option<send::Next>,
}

#[must_use = "method completion can free a blocked content route"]
pub(crate) enum Next<'b, 'd> {
    Idle {
        freed: channel::Freed,
    },
    Resume {
        next: send::Next,
        freed: channel::Freed,
    },
    Replay {
        freed: channel::Freed,
    },
    Close {
        freed: channel::Freed,
    },
    Cancel {
        cancel: consumer::Cancel<'b, 'd>,
        freed: channel::Freed,
    },
    ReplayCancel {
        cancel: resident::Short<'b, 'd>,
        freed: channel::Freed,
    },
}

pub(crate) enum Head {
    Empty,
    Waiting,
    Sent(method::Kind),
}

pub(crate) struct Methods<'c, 'b, 'd, const ID: u8> {
    wakes: store::Store<'d>,
    order: Order<'c, 'b, 'd>,
    pub(in crate::state::channel) flight: flight::Flight<'c, 'b, 'd, ID>,
    user_capacity: capacity::Count,
    storage_capacity: num::NonZero<u32>,
}

impl<'c, 'b, 'd, const ID: u8> Methods<'c, 'b, 'd, ID> {
    pub(crate) fn try_new(
        user: capacity::Count,
        store: num::NonZero<u32>,
        driver: driver::Reference<'d>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            wakes: store::Store::new(driver),
            order: Order::try_new(capacity::Count::new(store.get()))?,
            flight: flight::Flight::new(),
            user_capacity: user,
            storage_capacity: store,
        })
    }

    pub(crate) fn head(&self) -> Head {
        match self.order.head() {
            Some((_, entry)) if entry.sent => Head::Sent(entry.expect),
            Some(_) => Head::Waiting,
            None => Head::Empty,
        }
    }

    pub(crate) fn sent(&self) -> Option<(MethodKey, method::Kind)> {
        let (key, state) = self.order.head()?;
        state
            .sent
            .then_some((MethodKey::from_raw(key), state.expect))
    }

    pub(crate) fn is_quiescent(&self) -> bool {
        self.order.is_empty() && self.flight.is_empty()
    }

    /// Uses this channel's consumer key within the admitted user + consumers + 1 slots.
    pub(crate) fn vacant_user(&mut self, key: consumer::Key) -> Option<Vacant<'_, 'c, 'b, 'd>> {
        let index = self.user_capacity.raw() + key.index();
        self.order.at(index).map(Vacant)
    }

    pub(crate) fn retire(
        &mut self,
        key: consumer::Key,
        closing: bool,
        busy: bool,
    ) -> Option<Option<send::Next>> {
        let next = self.vacant_user(key)?.retire(key, !closing && !busy);
        Some(if closing && !busy {
            self.next::<false>().1
        } else {
            next
        })
    }

    pub(crate) fn vacant(&mut self) -> Option<Vacant<'_, 'c, 'b, 'd>> {
        let index = self.storage_capacity.get() - 1;
        self.order.at(index).map(Vacant)
    }

    pub(crate) fn replay(
        &mut self,
        expect: method::Kind,
    ) -> Result<Permit<'_, 'c, 'b, 'd, ID>, failure::Error> {
        let front = self.order.head().map(|head| MethodKey::from_raw(head.0));
        let index = self.storage_capacity.get() - 1;
        let (raw, issued) = self
            .order
            .at(index)
            .ok_or_else(|| failure::Error::Capacity(wire::Capacity::MethodReplay))?
            .issue();
        let key = MethodKey::from_raw(raw);
        if let Some(actual) = front {
            return Err(failure::Error::Protocol(wire::Fault::MethodOrder {
                expected: num::NonZero::from(key),
                actual: Some(num::NonZero::from(actual)),
            }));
        }
        self.flight.vacant(key).map_err(failure::Error::Protocol)?;
        let state = issued
            .push::<false>(entries::Pending::replay(expect))
            .into_mut();
        Ok(Permit::new(key, state, &mut self.flight))
    }

    pub(crate) fn enqueue<'o>(
        &mut self,
        phase: &mut channel::Phase,
        expect: method::Kind,
        owner: &'o crate::service::Coord<'d, ID>,
        index: channels::Index<'_, ID>,
        lease: channels::Lease<'d, ID>,
    ) -> Result<cancel::Ticket<'o, 'd, lanes::Method, ID>, failure::Error> {
        let next = match (*phase, expect) {
            (channel::Phase::Closed, method::Kind::Open) => Some(channel::Phase::Opening),
            (channel::Phase::Open, _) => None,
            _ => return Err(failure::Error::Closed),
        };
        let (raw, issued) = self
            .order
            .in_range(0..self.user_capacity.raw())
            .ok_or_else(|| failure::Error::Capacity(wire::Capacity::Method))?
            .issue();
        let key = MethodKey::from_raw(raw);
        let admitted = cancel::Ticket::try_new(owner, index, lease, lanes::Slot::from(key), key)
            .map_err(failure::Error::Cancellation)?;
        issued.push::<false>(entries::Pending::user(expect));
        if let Some(next) = next {
            *phase = next;
        }
        Ok(admitted)
    }

    pub(crate) fn claim(
        &mut self,
        channel: u16,
        next: &send::Next,
    ) -> Result<send::Pending<'_, 'b, 'd>, wire::Fault> {
        let expected = next.key();
        let cursor = self.order.front().ok_or(wire::Fault::ControlMethod {
            channel,
            expected: num::NonZero::from(expected),
            actual: None,
        })?;
        let actual = MethodKey::from_raw(cursor.key());
        if actual != expected {
            return Err(wire::Fault::ControlMethod {
                channel,
                expected: num::NonZero::from(expected),
                actual: Some(num::NonZero::from(actual)),
            });
        }
        let state = cursor
            .into_mut()
            .send()
            .map_err(|actual| wire::Fault::MethodState {
                method: Some(num::NonZero::from(expected)),
                expected: Method::Control,
                actual,
            })?;
        Ok(send::Pending::new(state))
    }

    pub(crate) fn next<const REPLAY: bool>(&mut self) -> (bool, Option<send::Next>) {
        loop {
            let Some(member) = self.order.front() else {
                return (false, None);
            };
            let state = member.get();
            if state.is_control() {
                let next = if state.sent {
                    None
                } else {
                    Some(send::Next::new(MethodKey::from_raw(member.key())))
                };
                if REPLAY {
                    member.into_mut().origin = entries::Origin::Replay;
                }
                return (true, next);
            }
            if state.sent {
                return (true, None);
            }
            if state.expect == method::Kind::CloseOk && member.has_next() {
                member.move_to_back();
                continue;
            }
            self.wakes.wake_once(&state.waker);
            return (true, None);
        }
    }

    pub(crate) fn reserve<Text>(
        &mut self,
        key: MethodKey,
        active: bool,
    ) -> Result<Option<Permit<'_, 'c, 'b, 'd, ID>>, failure::Error<Text>> {
        let member = sealed::pending::<true, _>(&mut self.order, key)?;
        if !member.is_front() || active {
            return Ok(None);
        }
        self.flight.vacant(key).map_err(failure::Error::Protocol)?;
        Ok(Some(Permit::new(key, member.into_mut(), &mut self.flight)))
    }

    pub(crate) fn register(
        &mut self,
        key: MethodKey,
        wake: Address<'d>,
    ) -> Result<(), failure::Error> {
        let member = sealed::pending::<false, _>(&mut self.order, key)?;
        self.wakes.set(&member.get().waker, wake);
        Ok(())
    }

    pub(crate) fn poll(
        &mut self,
        key: MethodKey,
        wake: Address<'d>,
    ) -> Result<
        Option<
            Result<protocol::Response<'c, 'b, 'd, consumer::Key>, terminal::Outcome<'c, 'b, 'd>>,
        >,
        failure::Error,
    > {
        Ok(
            match self
                .order
                .entry(key.raw())
                .map_err(failure::Error::Method)?
            {
                keyed::Entry::Pending(member) => {
                    self.wakes.set(&member.get().waker, wake);
                    None
                }
                keyed::Entry::Ready(ready) => Some(ready.remove().outcome),
            },
        )
    }

    pub(crate) fn reap(
        &mut self,
        phase: &mut channel::Phase,
        active: bool,
        id: num::NonZero<u64>,
    ) -> Result<DetachResult, failure::Error> {
        let parts = key::Parts::from_raw(id).ok_or_else(|| failure::Error::MethodIdentity(id))?;
        let key = key::Handle::from_parts(parts);
        let (action, resume) = match self.order.entry(key).map_err(failure::Error::Method)? {
            keyed::Entry::Ready(ready) => {
                let ready = ready.remove();
                let action = match (ready.expect, ready.outcome) {
                    (method::Kind::Open, Ok(protocol::Response::Empty(method::Kind::Open)))
                        if *phase == channel::Phase::Open =>
                    {
                        DetachAction::CloseAbandonedOpen
                    }
                    (_, Ok(protocol::Response::BasicConsumeOk(_, key))) => {
                        DetachAction::RetireConsumer(key)
                    }
                    _ => DetachAction::None,
                };
                (action, false)
            }
            keyed::Entry::Pending(member) if member.get().sent => {
                let state = member.into_mut();
                state.origin = entries::Origin::Detached;
                state.waker.clear();
                (DetachAction::None, false)
            }
            keyed::Entry::Pending(member) => {
                let front = member.is_front();
                match member.get().expect {
                    method::Kind::Open => *phase = channel::Phase::Closed,
                    method::Kind::CloseOk => *phase = channel::Phase::Open,
                    _ => {}
                }
                member.discard();
                (DetachAction::None, front && !active)
            }
        };
        let control = if resume { self.next::<false>().1 } else { None };
        Ok(DetachResult { action, control })
    }
}

const _: () = {
    let word = mem::size_of::<usize>();

    assert!(
        mem::size_of::<Next<'static, 'static>>()
            == mem::size_of::<consumer::Cancel<'static, 'static>>() + word
    );
    assert!(
        mem::size_of::<Option<Next<'static, 'static>>>()
            == mem::size_of::<Next<'static, 'static>>()
    );
    assert!(mem::size_of::<Methods<'_, '_, '_, 0>>() <= 15 * mem::size_of::<u64>());
};
