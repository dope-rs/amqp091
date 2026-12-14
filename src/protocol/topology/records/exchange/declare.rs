use o3::buffer::resident::Budget;
use o3::depot::map::keyed;

use crate::failure;
use crate::protocol::topology::store;
use crate::protocol::wire::schema::exchange;
use crate::protocol::wire::text::short;
use crate::protocol::wire::{self, Stored};

pub(crate) struct Declare<'d> {
    record: Stored<'d, exchange::Declare, 2>,
}

#[derive(Clone, Copy)]
pub(crate) struct Named<'a> {
    name: short::Short<'a>,
    hash: u64,
}

impl<'a> Named<'a> {
    pub(in crate::protocol::topology) fn of(name: short::Short<'a>) -> Self {
        Self {
            name,
            hash: wire::Fingerprint::of(name.value().as_bytes()).get(),
        }
    }
}

impl keyed::Cell for Declare<'_> {
    fn home(&self) -> u64 {
        Named::of(self.name()).hash
    }
}

impl<'d> keyed::Probe<Declare<'d>> for Named<'_> {
    fn hash(self) -> u64 {
        self.hash
    }

    fn same<'r>(self, item: &'r Declare<'d>) -> Option<&'r Declare<'d>> {
        (item.name() == self.name).then_some(item)
    }
}

impl store::Row for Declare<'_> {
    type Leaf = ((), ());
    type Seek<'a>
        = Named<'a>
    where
        Self: 'a;

    fn seek(&self, hash: u64) -> Named<'_> {
        Named {
            name: self.name(),
            hash,
        }
    }
}

impl<'d> Declare<'d> {
    pub(crate) fn capture(
        budget: &Budget<'d>,
        encoded: wire::Encoded<'_, exchange::Declare>,
        fields: [short::Short<'_>; 2],
    ) -> Result<Self, failure::Error> {
        let record = encoded.capture(budget, fields)?;
        Ok(Self { record })
    }

    pub(crate) fn name(&self) -> short::Short<'_> {
        self.record.field(exchange::Declare::NAME)
    }

    pub(in crate::protocol) const fn wire(&self) -> &Stored<'d, exchange::Declare, 2> {
        &self.record
    }
}
