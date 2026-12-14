use o3::base::cell::region;

use crate::adapter::conn;
use crate::failure::terminal;
use crate::protocol::wire::text::resident;
use crate::state::conn::core::Core;
use crate::state::shared;
use crate::{failure, service};

#[derive(Clone, Copy)]
pub(in crate::adapter) struct Gate<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    pub(in crate::adapter) core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
    pub(in crate::adapter) ready: conn::Ready<'d, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Gate<'o, 'r, 'c, 'b, 'd, ID> {
    pub(in crate::adapter) const fn new(
        core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
        ready: conn::Ready<'d, ID>,
    ) -> Self {
        Self { core, ready }
    }

    pub(in crate::adapter) const fn core(self) -> &'o crate::service::Domain<'r, 'c, 'b, 'd, ID> {
        self.core
    }

    pub(in crate::adapter) const fn epoch(self) -> conn::Epoch<'d, ID> {
        self.ready.epoch()
    }

    pub(in crate::adapter) fn read<'a>(
        self,
        access: &'a region::Token<region::Identity<'d>>,
    ) -> service::EpochAccess<'c, 'b, 'd, &'a shared::Session<'r, 'c, 'b, 'd, ID>>
    where
        'o: 'a,
    {
        let target = self.epoch().raw();
        let active = self.core.transport.is_active(target);
        let state = access.borrow(&self.core.session);
        if active && state.connection.lifecycle.status().ready() == Some(target) {
            service::EpochAccess::Live(state)
        } else {
            self.terminal(&state.connection)
        }
    }

    pub(in crate::adapter) fn with<'a>(
        self,
        access: &'a mut region::Token<region::Identity<'d>>,
    ) -> service::EpochAccess<'c, 'b, 'd, &'a mut shared::Session<'r, 'c, 'b, 'd, ID>>
    where
        'o: 'a,
    {
        let target = self.epoch().raw();
        let active = self.core.transport.is_active(target);
        let state = access.borrow_mut(&self.core.session);
        if active && state.connection.lifecycle.status().ready() == Some(target) {
            service::EpochAccess::Live(state)
        } else {
            self.terminal(&state.connection)
        }
    }

    pub(in crate::adapter) fn error(
        self,
        access: &mut region::Token<region::Identity<'d>>,
        error: failure::Error<resident::Short<'b, 'd>>,
    ) -> failure::Runtime<'c, 'b, 'd, ID> {
        access
            .borrow(&self.core.session)
            .connection
            .lifecycle
            .status()
            .terminal(self.epoch().raw())
            .map(terminal::Outcome::retain)
            .map_or(failure::Runtime::Local(error), terminal::Outcome::branded)
    }

    fn terminal<R>(self, state: &Core<'c, 'b, 'd, ID>) -> service::EpochAccess<'c, 'b, 'd, R> {
        state
            .lifecycle
            .status()
            .terminal(self.epoch().raw())
            .map(terminal::Outcome::retain)
            .map_or(
                service::EpochAccess::Unknown,
                service::EpochAccess::Terminal,
            )
    }
}

const _: () = assert!(
    std::mem::size_of::<Gate<'static, 'static, 'static, 'static, 'static, 0>>()
        == std::mem::size_of::<
            &'static crate::service::Domain<'static, 'static, 'static, 'static, 0>,
        >() + std::mem::size_of::<conn::Ready<'static, 0>>()
);
