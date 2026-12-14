use o3::buffer::resident::Budget;
use o3::depot::map::keyed;

use crate::failure;
use crate::protocol::topology::{need, store};
use crate::protocol::wire::schema::exchange;
use crate::protocol::wire::text::short;
use crate::protocol::wire::{self, Stored};

pub(crate) struct Bind<'d> {
    record: Stored<'d, exchange::Bind, 3>,
}

#[derive(Clone, Copy)]
pub(crate) struct Linked<'a> {
    dest: short::Short<'a>,
    source: short::Short<'a>,
    route: short::Short<'a>,
    args: &'a [u8],
    hash: u64,
}

impl<'a> Linked<'a> {
    pub(in crate::protocol::topology) fn of(
        dest: short::Short<'a>,
        source: short::Short<'a>,
        route: short::Short<'a>,
        args: wire::Identity<'a>,
    ) -> Self {
        Self {
            dest,
            source,
            route,
            args: args.bytes(),
            hash: need::Route::hash(dest, source, route, args.fingerprint()),
        }
    }
}

impl keyed::Cell for Bind<'_> {
    fn home(&self) -> u64 {
        need::Route::hash(
            self.destination(),
            self.source(),
            self.routing_key(),
            wire::Fingerprint::of(self.arguments()),
        )
    }
}

impl<'d> keyed::Probe<Bind<'d>> for Linked<'_> {
    fn hash(self) -> u64 {
        self.hash
    }

    fn same<'r>(self, item: &'r Bind<'d>) -> Option<&'r Bind<'d>> {
        item.matches(self.dest, self.source, self.route, self.args)
            .then_some(item)
    }
}

impl store::Row for Bind<'_> {
    type Leaf = ((), (((),),));
    type Seek<'a>
        = Linked<'a>
    where
        Self: 'a;

    fn seek(&self, hash: u64) -> Linked<'_> {
        Linked {
            dest: self.destination(),
            source: self.source(),
            route: self.routing_key(),
            args: self.arguments(),
            hash,
        }
    }
}

impl<'d> Bind<'d> {
    pub(crate) fn capture(
        budget: &Budget<'d>,
        encoded: wire::Encoded<'_, exchange::Bind>,
        fields: [short::Short<'_>; 3],
    ) -> Result<Self, failure::Error> {
        let record = encoded.capture(budget, fields)?;
        Ok(Self { record })
    }

    pub(crate) fn destination(&self) -> short::Short<'_> {
        self.record.field(exchange::Bind::DESTINATION)
    }

    pub(crate) fn source(&self) -> short::Short<'_> {
        self.record.field(exchange::Bind::SOURCE)
    }

    pub(crate) fn routing_key(&self) -> short::Short<'_> {
        self.record.field(exchange::Bind::ROUTING_KEY)
    }

    pub(in crate::protocol::topology) fn arguments(&self) -> &[u8] {
        &self.record.tail()[1..]
    }

    pub(in crate::protocol::topology) fn matches(
        &self,
        dest: short::Short<'_>,
        source: short::Short<'_>,
        route: short::Short<'_>,
        args: &[u8],
    ) -> bool {
        self.destination() == dest
            && self.source() == source
            && self.routing_key() == route
            && self.arguments() == args
    }

    pub(in crate::protocol) const fn wire(&self) -> &Stored<'d, exchange::Bind, 3> {
        &self.record
    }
}
