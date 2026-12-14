use std::{mem, task};

use dope::core::driver::schedule::ready::wake;
use dope::core::driver::schedule::ready::wake::fanout;
use dope::manifold::client::close::{LocalOrigin, Reason};
use o3::base::cell::region;

use crate::RouteId;
use crate::adapter::Gate;
use crate::failure::terminal;
use crate::protocol::method::conn::{CloseRef, UpdateSecret};
use crate::state::conn::Change;
use crate::state::conn::status::Status;
use crate::{failure, protocol, service};

mod command;
mod epoch;
mod ready;
mod view;

pub use command::Command;
pub use epoch::Epoch;
pub use ready::Ready;
pub use view::View;

pub trait Scope<'d, const ID: u8>: Copy {
    type Wait<'o>: Default
    where
        'd: 'o;

    fn poll<'o, 'r: 'o, 'c: 'r, 'b: 'c>(
        self,
        observe: Observe<'o, 'r, 'c, 'b, 'd, ID>,
        wait: &mut Self::Wait<'o>,
        access: &mut region::Token<region::Identity<'d>>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<Ready<'d, ID>, failure::Runtime<'c, 'b, 'd, ID>>>
    where
        'd: 'b;
}

impl<'d, const ID: u8> Scope<'d, ID> for Ready<'d, ID> {
    type Wait<'o>
        = ()
    where
        'd: 'o;

    fn poll<'o, 'r: 'o, 'c: 'r, 'b: 'c>(
        self,
        _: Observe<'o, 'r, 'c, 'b, 'd, ID>,
        _: &mut (),
        _: &mut region::Token<region::Identity<'d>>,
        _: wake::Address<'d>,
    ) -> task::Poll<Result<Ready<'d, ID>, failure::Runtime<'c, 'b, 'd, ID>>>
    where
        'd: 'b,
    {
        task::Poll::Ready(Ok(self))
    }
}

impl<'d, const ID: u8> Scope<'d, ID> for () {
    type Wait<'o>
        = fanout::Registration<'o, 'd>
    where
        'd: 'o;

    fn poll<'o, 'r: 'o, 'c: 'r, 'b: 'c>(
        self,
        observe: Observe<'o, 'r, 'c, 'b, 'd, ID>,
        wait: &mut Self::Wait<'o>,
        access: &mut region::Token<region::Identity<'d>>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<Ready<'d, ID>, failure::Runtime<'c, 'b, 'd, ID>>>
    where
        'd: 'b,
    {
        observe.poll_ready(access, wait, wake)
    }
}

/// One-word connection capability root. It has projection authority only.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Connection<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Connection<'o, 'r, 'c, 'b, 'd, ID> {
    pub(super) const fn new(core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>) -> Self {
        Self { core }
    }

    pub const fn observe(self) -> Observe<'o, 'r, 'c, 'b, 'd, ID> {
        Observe { core: self.core }
    }

    pub const fn control(self) -> Control<'o, 'r, 'c, 'b, 'd, ID> {
        Control { core: self.core }
    }
}

/// Read-only connection authority.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Observe<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    pub(in crate::adapter) core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Observe<'o, 'r, 'c, 'b, 'd, ID> {
    pub fn read<'a>(
        self,
        access: &'a region::Token<region::Identity<'d>>,
    ) -> View<'a, 'r, 'c, 'b, 'd, ID>
    where
        'o: 'a,
    {
        View {
            state: access.borrow(&self.core.session),
        }
    }

    pub fn read_in<'a>(
        self,
        access: &'a region::Token<region::Identity<'d>>,
        ready: Ready<'d, ID>,
    ) -> Result<View<'a, 'r, 'c, 'b, 'd, ID>, failure::Runtime<'c, 'b, 'd, ID>>
    where
        'o: 'a,
    {
        match Gate::new(self.core, ready).read(access) {
            service::EpochAccess::Live(state) => Ok(View { state }),
            service::EpochAccess::Terminal(cause) => Err(cause.branded()),
            service::EpochAccess::Unknown => Err(failure::Runtime::from(failure::Error::Closed)),
        }
    }

    pub fn is_active(self, epoch: Epoch<'d, ID>) -> bool {
        self.core.transport.is_active(epoch.raw())
    }

    pub fn negotiated(
        self,
        access: &region::Token<region::Identity<'d>>,
        epoch: Epoch<'d, ID>,
    ) -> Result<protocol::Negotiated, failure::Runtime<'c, 'b, 'd, ID>> {
        let active = self.core.transport.is_active(epoch.raw());
        let state = access.borrow(&self.core.session);
        if active {
            Ok(state.connection.negotiated())
        } else {
            Err(state
                .connection
                .lifecycle
                .status()
                .terminal(epoch.raw())
                .map(terminal::Outcome::retain)
                .map_or(
                    failure::Runtime::from(failure::Error::Closed),
                    terminal::Outcome::branded,
                ))
        }
    }

    pub fn poll_retired(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        target: Epoch<'d, ID>,
        wait: &mut fanout::Registration<'o, 'd>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<(), failure::Runtime<'c, 'b, 'd, ID>>> {
        let state = access.borrow(&self.core.session);
        let live = state.connection.lifecycle.status().source() == Some(target.raw());
        if !live || !self.core.transport.is_active(target.raw()) {
            wait.clear();
            return task::Poll::Ready(Ok(()));
        }
        if let Err(error) = self.core.coordination.waiters().watch_state(wait, &wake) {
            return task::Poll::Ready(Err(failure::Runtime::from(error)));
        }
        task::Poll::Pending
    }

    pub fn poll_unblock(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        wait: &mut fanout::Registration<'o, 'd>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<(), failure::Runtime<'c, 'b, 'd, ID>>> {
        let state = access.borrow(&self.core.session);
        let status = state.connection.lifecycle.status();
        let error = if let Some(error) = status.rejection() {
            Some(failure::Runtime::from(error))
        } else {
            status
                .failure()
                .map(terminal::Outcome::retain)
                .map(terminal::Outcome::branded)
        };
        if let Some(error) = error {
            wait.clear();
            return task::Poll::Ready(Err(error));
        }
        if state.connection.blocked().is_none() {
            wait.clear();
            return task::Poll::Ready(Ok(()));
        }
        match self.core.coordination.waiters().watch_flow(wait, &wake) {
            Ok(()) => task::Poll::Pending,
            Err(error) => task::Poll::Ready(Err(failure::Runtime::from(error))),
        }
    }

    pub fn poll_epoch(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        wait: &mut fanout::Registration<'o, 'd>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<Epoch<'d, ID>, failure::Runtime<'c, 'b, 'd, ID>>> {
        match self.poll_state::<false>(access, wait, wake) {
            task::Poll::Ready(Ok(id)) => task::Poll::Ready(Ok(Epoch::from_raw(id))),
            task::Poll::Ready(Err(error)) => task::Poll::Ready(Err(error)),
            task::Poll::Pending => task::Poll::Pending,
        }
    }

    pub fn poll_ready(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        wait: &mut fanout::Registration<'o, 'd>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<Ready<'d, ID>, failure::Runtime<'c, 'b, 'd, ID>>> {
        match self.poll_state::<true>(access, wait, wake) {
            task::Poll::Ready(Ok(id)) => task::Poll::Ready(Ok(Ready::from_raw(id))),
            task::Poll::Ready(Err(error)) => task::Poll::Ready(Err(error)),
            task::Poll::Pending => task::Poll::Pending,
        }
    }

    fn poll_state<const READY: bool>(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        wait: &mut fanout::Registration<'o, 'd>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<RouteId<'d, ID>, failure::Runtime<'c, 'b, 'd, ID>>> {
        let state = access.borrow(&self.core.session);
        let status = state.connection.lifecycle.status();
        if let Some(error) = status.rejection() {
            wait.clear();
            return task::Poll::Ready(Err(failure::Runtime::from(error)));
        }
        'terminal: {
            let cause: &terminal::Lease<'c, 'b, 'd> = match status {
                Status::Closing(_, cause, _) => cause,
                Status::Closed(_, cause, _, _) | Status::Failed(_, cause) => cause,
                _ => break 'terminal,
            };
            let cause = terminal::Outcome::retain(cause).branded();
            wait.clear();
            return task::Poll::Ready(Err(cause));
        }
        if let Some(epoch) = status.epoch() {
            if self.core.transport.is_active(epoch) {
                let target = if READY { status.ready() } else { Some(epoch) };
                if let Some(target) = target {
                    wait.clear();
                    return task::Poll::Ready(Ok(target));
                }
            } else {
                match access.borrow_mut(&self.core.session).retire_epoch(epoch) {
                    Change::Applied => self.core.coordination.waiters().wake_all(),
                    Change::Ignored => {}
                }
            }
        }
        match self.core.coordination.waiters().watch_state(wait, &wake) {
            Ok(()) => task::Poll::Pending,
            Err(error) => task::Poll::Ready(Err(failure::Runtime::from(error))),
        }
    }
}

/// Connection command admission authority.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Control<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Control<'o, 'r, 'c, 'b, 'd, ID> {
    pub fn retire(self, access: &mut region::Token<region::Identity<'d>>, epoch: Epoch<'d, ID>) {
        let retire = access.borrow_mut(&self.core.session).retire(
            epoch.raw(),
            failure::Reason::Local(LocalOrigin::ScheduledRotation),
        );
        self.core.transport.close(
            epoch.raw(),
            retire.abort(Reason::Local(LocalOrigin::ScheduledRotation)),
        );
        self.core.coordination.waiters().wake_all();
    }

    pub fn start<'text>(
        self,
        ready: Ready<'d, ID>,
        code: u16,
        text: &'text str,
    ) -> Command<'o, 'r, 'c, 'b, 'd, CloseRef<'text>, ID, false> {
        Command::new(self.core, ready, CloseRef::new(code, text))
    }

    pub fn close<'text>(
        self,
        ready: Ready<'d, ID>,
        code: u16,
        text: &'text str,
    ) -> Command<'o, 'r, 'c, 'b, 'd, CloseRef<'text>, ID> {
        Command::new(self.core, ready, CloseRef::new(code, text))
    }

    pub fn renew<'a>(
        self,
        ready: Ready<'d, ID>,
        update: UpdateSecret<'a>,
    ) -> Command<'o, 'r, 'c, 'b, 'd, UpdateSecret<'a>, ID> {
        Command::new(self.core, ready, Ok(update))
    }
}

const _: () =
    assert!(mem::size_of::<Connection<'_, '_, '_, '_, '_, 0>>() == mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Observe<'_, '_, '_, '_, '_, 0>>() == mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Control<'_, '_, '_, '_, '_, 0>>() == mem::size_of::<usize>());
