use o3::buffer::resident::Budget;
use o3::depot::map::keyed;

use crate::failure;
use crate::protocol::topology::records::queue::{self, Key};
use crate::protocol::topology::{need, store};
use crate::protocol::wire::schema::queues;
use crate::protocol::wire::text::short;
use crate::protocol::wire::{self, Stored};

pub(crate) struct Bind<'d, const ID: u8, const UNBIND: bool = false> {
    record: Stored<'d, queues::Binding, 3>,
    queue: Option<Key<'d, ID>>,
}

#[derive(Clone, Copy)]
pub(crate) struct Bound<'a, 'd, const ID: u8> {
    queue: Option<Key<'d, ID>>,
    name: short::Short<'a>,
    source: short::Short<'a>,
    route: Option<short::Short<'a>>,
    args: &'a [u8],
    hash: u64,
}

impl<'a, 'd, const ID: u8> Bound<'a, 'd, ID> {
    pub(in crate::protocol::topology) fn of(
        queue: Option<Key<'d, ID>>,
        name: short::Short<'a>,
        source: short::Short<'a>,
        route: Option<short::Short<'a>>,
        args: wire::Identity<'a>,
    ) -> Self {
        Self {
            queue,
            name,
            source,
            route,
            args: args.bytes(),
            hash: need::Binding::hash(queue, name, source, route, args.fingerprint()),
        }
    }
}

impl<const ID: u8> keyed::Cell for Bind<'_, ID> {
    fn home(&self) -> u64 {
        need::Binding::hash(
            self.key(),
            self.name(),
            self.exchange(),
            self.routing_key(),
            wire::Fingerprint::of(self.arguments()),
        )
    }
}

impl<'d, const ID: u8> keyed::Probe<Bind<'d, ID>> for Bound<'_, 'd, ID> {
    fn hash(self) -> u64 {
        self.hash
    }

    fn same<'r>(self, item: &'r Bind<'d, ID>) -> Option<&'r Bind<'d, ID>> {
        item.matches(self.queue, self.name, self.source, self.route, self.args)
            .then_some(item)
    }
}

impl<'d, const ID: u8> store::Row for Bind<'d, ID> {
    type Leaf = ((), ((),));
    type Seek<'a>
        = Bound<'a, 'd, ID>
    where
        Self: 'a;

    fn seek(&self, hash: u64) -> Bound<'_, 'd, ID> {
        Bound {
            queue: self.key(),
            name: self.name(),
            source: self.exchange(),
            route: self.routing_key(),
            args: self.arguments(),
            hash,
        }
    }
}

impl<'d, const ID: u8, const UNBIND: bool> Bind<'d, ID, UNBIND> {
    pub(crate) fn capture(
        budget: &Budget<'d>,
        queue: Option<Key<'d, ID>>,
        encoded: wire::Encoded<'_, queues::Binding>,
        fields: [short::Short<'_>; 3],
    ) -> Result<Self, failure::Error> {
        let record = encoded.capture(budget, fields)?;
        Ok(Self { record, queue })
    }

    pub(crate) fn name(&self) -> short::Short<'_> {
        self.record.field(queues::Binding::QUEUE)
    }

    pub(crate) const fn key(&self) -> Option<Key<'d, ID>> {
        self.queue
    }

    pub(in crate::protocol::topology) fn matches(
        &self,
        queue: Option<Key<'d, ID>>,
        name: short::Short<'_>,
        source: short::Short<'_>,
        route: Option<short::Short<'_>>,
        args: &[u8],
    ) -> bool {
        let target = match (self.queue, queue) {
            (Some(left), Some(right)) => left == right,
            (None, None) => self.name() == name,
            _ => false,
        };
        target
            && self.exchange() == source
            && self.routing_key() == route
            && self.arguments() == args
    }

    pub(crate) fn exchange(&self) -> short::Short<'_> {
        self.record.field(queues::Binding::EXCHANGE)
    }

    pub(crate) fn routing_key(&self) -> Option<short::Short<'_>> {
        queue::routing_key(self.name(), self.record.field(queues::Binding::ROUTING_KEY))
    }

    pub(in crate::protocol::topology) fn arguments(&self) -> &[u8] {
        &self.record.tail()[usize::from(!UNBIND)..]
    }

    pub(in crate::protocol) const fn wire(&self) -> &Stored<'d, queues::Binding, 3> {
        &self.record
    }
}
