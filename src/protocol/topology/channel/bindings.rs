use std::{iter, num::NonZero};

use o3::alloc;
use o3::base::cell::region;

use crate::protocol::topology::plan::Set;
use crate::protocol::topology::records::{exchange, queue};
use crate::protocol::topology::{Record, store};
use crate::protocol::wire;
use crate::protocol::wire::text::short;

pub(in crate::protocol::topology) struct Bindings<'c, 'd, const ID: u8> {
    pub(in crate::protocol::topology) queues: store::Dense<'c, queue::Bind<'d, ID>>,
    pub(in crate::protocol::topology) exchanges: store::Dense<'c, exchange::Bind<'d>>,
}

impl<'c, 'd, const ID: u8> Bindings<'c, 'd, ID> {
    pub(super) fn try_new(
        queues: Set,
        routes: Set,
        bound: region::Seed<'c, ((), ((),))>,
        linked: region::Seed<'c, ((), (((),),))>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            queues: store::Dense::try_new(queues, bound)?,
            exchanges: store::Dense::try_new(routes, linked)?,
        })
    }

    pub(super) fn remove_queue(
        &mut self,
        spec: &queue::Bind<'d, ID, true>,
        record: Option<&Record<'c, '_, 'd>>,
    ) {
        let args = wire::Identity::of(spec.arguments());
        let route = spec.routing_key();
        let current = record.map(|record| short::Short::from(record.get().server_name()));
        let alias = match (route, current) {
            (None, Some(name)) => Some(Some(name)),
            (Some(route), Some(name)) if route == name => Some(None),
            _ => None,
        };
        for route in iter::once(route).chain(alias) {
            for (target, name) in
                iter::once((spec.key(), spec.name())).chain(current.map(|name| (None, name)))
            {
                let seek = queue::Bound::of(target, name, spec.exchange(), route, args);
                self.queues.remove(seek);
            }
        }
    }

    pub(in crate::protocol::topology) fn remove_route(&mut self, spec: &exchange::Bind<'d>) {
        let seek = exchange::Linked::of(
            spec.destination(),
            spec.source(),
            spec.routing_key(),
            wire::Identity::of(spec.arguments()),
        );
        self.exchanges.remove(seek);
    }

    pub(super) fn forget_queue(&mut self, key: Option<queue::Key<'d, ID>>, name: short::Short<'_>) {
        let mut slot = NonZero::<u32>::MIN;
        while let Some(row) = self.queues.held(slot) {
            let gone = match row.get().key() {
                Some(stored) => Some(stored) == key,
                None => row.get().name() == name,
            };
            if gone {
                row.into_inner();
            } else {
                slot = slot.saturating_add(1);
            }
        }
    }

    pub(super) fn forget_route(&mut self, name: short::Short<'_>) {
        let mut slot = NonZero::<u32>::MIN;
        while let Some(row) = self.queues.held(slot) {
            if row.get().exchange().value() == name.value() {
                row.into_inner();
            } else {
                slot = slot.saturating_add(1);
            }
        }
        let mut slot = NonZero::<u32>::MIN;
        while let Some(row) = self.exchanges.held(slot) {
            let spec = row.get();
            if spec.source().value() == name.value() || spec.destination().value() == name.value() {
                row.into_inner();
            } else {
                slot = slot.saturating_add(1);
            }
        }
    }
}
