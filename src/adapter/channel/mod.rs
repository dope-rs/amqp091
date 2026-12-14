use std::{
    marker,
    mem::{align_of, size_of},
};

use dope::core::driver::schedule::ready::wake::{fanout, table};

pub(crate) mod receipt;
mod returned;
pub(in crate::adapter) mod route;

use dope::core::driver::schedule::ready::wake;
use dope_fiber::task::Fiber;
use o3::base::cell::region;
use o3::mem::{self, lease::Open};
use receipt::Receipt;
pub use returned::Returned;

use crate::adapter::{Gate, conn, consumer::Confirmed, method::Call, publish};
use crate::failure::{self, wire::Fault};
use crate::protocol::method::{Finish, tx};
use crate::service::{EpochAccess, cancel};
use crate::state::channel::cancel::lanes;
use crate::state::channel::returns;
use crate::state::{channels, shared};

#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
/// An exact channel generation branded to one port, driver lifetime and route.
pub struct Lease<'c, 'd, const ID: u8> {
    raw: channels::Lease<'d, ID>,
    scope: marker::PhantomData<fn(&'c ()) -> &'c ()>,
}

#[repr(transparent)]
pub struct Transaction<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>(
    Receipt<'o, 'r, 'c, 'b, 'd, ID>,
);

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Finish<(), Receipt<'o, 'r, 'c, 'b, 'd, ID>>
    for Transaction<'o, 'r, 'c, 'b, 'd, ID>
{
    fn finish((): (), receipt: Receipt<'o, 'r, 'c, 'b, 'd, ID>) -> Result<Self, failure::Error> {
        Ok(Self(receipt))
    }
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Transaction<'o, 'r, 'c, 'b, 'd, ID> {
    pub fn commit(
        &self,
    ) -> impl Fiber<'d, Output = Result<Confirmed<()>, failure::Runtime<'c, 'b, 'd, ID>>> {
        Call::new(self.0.core(), self.0.ready, self.0.lease(), tx::Commit)
    }

    pub fn rollback(
        &self,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> {
        Call::new(self.0.core(), self.0.ready, self.0.lease(), tx::Rollback)
    }

    pub fn publish<'exchange, 'key, 'props, 'body>(
        &self,
        draft: publish::Request<'exchange, 'key, 'props, 'body>,
    ) -> publish::Send<'exchange, 'key, 'props, 'body, 'o, 'r, 'c, 'b, 'd, ID> {
        publish::Publish::new(self.0.core()).send(self.0.ready, self.0.lease(), draft)
    }
}

pub struct Reservation<'o, 'c: 'o, 'd: 'c, const ID: u8> {
    cancellation: mem::Lease<cancel::Ticket<'o, 'd, lanes::Reservation, ID>, Open>,
    scope: marker::PhantomData<fn(&'c ()) -> &'c ()>,
}

impl<'c, 'd, const ID: u8> Reservation<'_, 'c, 'd, ID> {
    /// Commits the unique reservation and retires its cancellation authority.
    pub fn commit(self) -> Lease<'c, 'd, ID> {
        let (ticket, ()) = self.cancellation.into_parts();
        let raw = ticket.identity();
        ticket.complete();
        Lease::from_raw(raw)
    }

    pub fn cancel(self) {
        let (ticket, ()) = self.cancellation.into_parts();
        ticket.cancel();
    }

    pub fn id(&self) -> u16 {
        self.cancellation.sink().identity().id()
    }

    pub fn lease(&self) -> Lease<'c, 'd, ID> {
        Lease::from_raw(self.cancellation.sink().identity())
    }
}

impl<'d, const ID: u8> Lease<'_, 'd, ID> {
    pub(crate) const fn from_raw(raw: channels::Lease<'d, ID>) -> Self {
        Self {
            raw,
            scope: marker::PhantomData,
        }
    }

    pub(crate) const fn raw(self) -> channels::Lease<'d, ID> {
        self.raw
    }

    pub const fn id(self) -> u16 {
        self.raw.id()
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Channels<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Channels<'o, 'r, 'c, 'b, 'd, ID> {
    pub(super) const fn new(core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>) -> Self {
        Self { core }
    }

    pub fn reserve(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        target: conn::Ready<'d, ID>,
        id: u16,
    ) -> Result<Reservation<'o, 'c, 'd, ID>, failure::Runtime<'c, 'b, 'd, ID>> {
        let state = self.reap(access, target, Some(id))?;
        if id == 0 {
            return Err(failure::Error::Protocol(Fault::ChannelZero).into());
        }
        state.connection.try_channel(id)?;
        self.acquire::<true>(state, id)
    }

    pub fn next(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        target: conn::Ready<'d, ID>,
    ) -> Result<Reservation<'o, 'c, 'd, ID>, failure::Runtime<'c, 'b, 'd, ID>> {
        let state = self.reap(access, target, None)?;
        let max = state.connection.negotiated().channel_max;
        self.acquire::<false>(state, if max == 0 { u16::MAX } else { max })
    }

    fn acquire<const EXACT: bool>(
        self,
        state: &mut shared::Session<'r, 'c, 'b, 'd, ID>,
        bound: u16,
    ) -> Result<Reservation<'o, 'c, 'd, ID>, failure::Runtime<'c, 'b, 'd, ID>> {
        let ticket = state
            .routes
            .channels
            .acquire::<EXACT>(bound, &self.core.coordination)?;
        Ok(Reservation {
            cancellation: mem::Lease::open(ticket, ()),
            scope: marker::PhantomData,
        })
    }

    fn reap<'a>(
        self,
        access: &'a mut region::Token<region::Identity<'d>>,
        target: conn::Ready<'d, ID>,
        id: Option<u16>,
    ) -> Result<&'a mut shared::Session<'r, 'c, 'b, 'd, ID>, failure::Runtime<'c, 'b, 'd, ID>>
    where
        'o: 'a,
    {
        let state = match Gate::new(self.core, target).with(access) {
            EpochAccess::Live(state) => state,
            EpochAccess::Terminal(cause) => return Err(cause.branded()),
            EpochAccess::Unknown => return Err(failure::Error::Closed.into()),
        };
        let registry = &self.core.coordination.cancellations;
        let active = match id {
            Some(id) => {
                let Some(lease) = state.routes.lease(id) else {
                    return Ok(state);
                };
                let Some(view) = state.routes.project(lease) else {
                    return Ok(state);
                };
                let lane = registry
                    .lane(view.index, lanes::Kind::Reservation)
                    .map_err(failure::Error::Cancellation)?;
                let Some(active) = lane.front() else {
                    return Ok(state);
                };
                if active.lease != lease {
                    return Ok(state);
                }
                lane.pop_front()
            }
            None => registry.next(lanes::Kind::Reservation),
        };
        if let Some(active) = active {
            state.routes.collect(active.lease);
        }
        Ok(state)
    }

    pub fn current(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        id: u16,
    ) -> Option<Lease<'c, 'd, ID>> {
        access
            .borrow(&self.core.session)
            .routes
            .lease(id)
            .map(Lease::from_raw)
    }

    pub fn release(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        slot: Reservation<'o, 'c, 'd, ID>,
    ) {
        let lease = slot.commit();
        access
            .borrow_mut(&self.core.session)
            .routes
            .collect(lease.raw());
    }

    pub fn flow_active(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        target: conn::Ready<'d, ID>,
        lease: Lease<'c, 'd, ID>,
    ) -> Result<Option<bool>, failure::Runtime<'c, 'b, 'd, ID>> {
        match Gate::new(self.core, target).with(access) {
            EpochAccess::Live(state) => Ok(state.routes.project(lease.raw()).and_then(|route| {
                (!route.channel.is_retiring()).then(|| route.channel.control().is_flow())
            })),
            EpochAccess::Terminal(cause) => Err(cause.branded()),
            EpochAccess::Unknown => Err(failure::Runtime::from(failure::Error::Closed)),
        }
    }

    pub fn next_return(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        target: conn::Ready<'d, ID>,
        lease: Lease<'c, 'd, ID>,
        wait: &mut Option<table::Registration<'o, 'd>>,
        wake: wake::Address<'d>,
    ) -> Result<Option<Returned<'c, 'b, 'd>>, failure::Runtime<'c, 'b, 'd, ID>> {
        let stores = self.core.content.stores();
        let state = match Gate::new(self.core, target).with(access) {
            EpochAccess::Live(state) => state,
            EpochAccess::Terminal(cause) => {
                *wait = None;
                return Err(cause.branded());
            }
            EpochAccess::Unknown => {
                *wait = None;
                return Err(failure::Runtime::from(failure::Error::Closed));
            }
        };
        let Some(route) = state.routes.project(lease.raw()) else {
            *wait = None;
            return Err(failure::Runtime::from(failure::Error::Closed));
        };
        let next = route.channel.content(stores).next_return(wait, wake);
        if !matches!(next, Ok(returns::Next::Pending)) {
            *wait = None;
        }
        match next {
            Ok(returns::Next::Item {
                returned: item,
                freed,
            }) => {
                self.core
                    .content
                    .wake_route(target.epoch().raw(), freed)
                    .map_err(failure::Runtime::from)?;
                Ok(Some(item))
            }
            Ok(returns::Next::Pending) => Ok(None),
            Ok(returns::Next::Closed) => Err(failure::Runtime::from(failure::Error::Closed)),
            Err(error) => Err(failure::Runtime::from(failure::Error::Table(error))),
        }
    }

    pub fn watch_flow(
        self,
        wait: &mut fanout::Registration<'o, 'd>,
        wake: &wake::Address<'d>,
    ) -> Result<(), failure::Error> {
        self.core.coordination.waiters().watch_flow(wait, wake)
    }
}

const _: () = assert!(size_of::<Channels<'_, '_, '_, '_, '_, 0>>() == size_of::<usize>());
const _: () = assert!(size_of::<Lease<'_, '_, 0>>() == size_of::<channels::Lease<'_, 0>>());
const _: () = assert!(align_of::<Lease<'_, '_, 0>>() == align_of::<channels::Lease<'_, 0>>());
const _: () = assert!(size_of::<Reservation<'_, '_, '_, 0>>() == 3 * size_of::<usize>());
