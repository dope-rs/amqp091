use o3::buffer::{hold, pool, storage::Shared};
use o3::depot::arena::pool::recycle;
use o3::depot::capacity;
use o3::{alloc, depot, mem};

use crate::failure::wire;
use crate::message::content::ReturnText;
use crate::protocol::method::basic;
use crate::service::content::wait::{resource, wake};
use crate::service::content::{entry, pending};
use crate::state::channel::consumer::delivery;
use crate::state::channel::returns;

pub(in crate::service) struct Owners {
    delivery: capacity::Count,
    returned: capacity::Count,
    pub(in crate::service) fragments: capacity::Count,
    owners: capacity::Count,
}

pub(crate) struct Pool<'b, 'd> {
    pub(super) compact: &'b pool::Pool,
    delivery: recycle::Store<mem::raw::Storage<entry::Content<'b, 'd>, entry::Entry<'b, 'd>>>,
    returned:
        recycle::Store<mem::raw::Storage<entry::Content<'b, 'd>, entry::Entry<'b, 'd, ReturnText>>>,
    wake: wake::Wake<'b, 'd>,
    pub(super) fragments: &'b depot::raw::Arena<Shared<hold::Owner<'d>>>,
    owners: capacity::Count,
}

impl Owners {
    pub(in crate::service) fn try_new(
        delivery: capacity::Count,
        returned: capacity::Count,
        frags: capacity::Count,
    ) -> Result<Self, wire::Config> {
        let sum = u64::from(delivery.raw()) + u64::from(returned.raw()) + u64::from(frags.raw());
        let owners = match u32::try_from(sum) {
            Ok(owners) => capacity::Count::new(owners),
            Err(error) => {
                return Err(wire::Config::ContentOwners {
                    delivery,
                    returned,
                    fragments: frags,
                    error,
                });
            }
        };
        Ok(Self {
            delivery,
            returned,
            fragments: frags,
            owners,
        })
    }
}

impl<'b, 'd> Pool<'b, 'd> {
    pub(in crate::service) fn try_new(
        owners: Owners,
        compact: &'b pool::Pool,
        segments: &'b depot::raw::Arena<Shared<hold::Owner<'d>>>,
        wake: wake::Wake<'b, 'd>,
    ) -> Result<Self, alloc::Error> {
        let Owners {
            delivery,
            returned,
            fragments: _,
            owners,
        } = owners;
        Ok(Self {
            compact,
            delivery: recycle::Store::try_new(delivery)?,
            returned: recycle::Store::try_new(returned)?,
            wake,
            fragments: segments,
            owners,
        })
    }

    pub(crate) fn owners(&self) -> capacity::Count {
        self.owners
    }

    fn try_slot(
        &self,
        method: basic::Deliver<'_>,
        again: bool,
    ) -> Result<entry::Slot<'_, 'b, 'd>, resource::Slot> {
        let slot = self.delivery.take().ok_or(resource::Slot::Delivery)?;
        Ok(entry::Slot::bind(
            slot,
            self.wake,
            (method.delivery_tag, again),
            &method.text,
        ))
    }

    pub(crate) fn get<'r, 'c>(
        &'c self,
        method: basic::Deliver<'_>,
        again: bool,
        count: u32,
    ) -> Result<pending::Pending<'r, 'c, 'b, 'd>, resource::Slot> {
        Ok(pending::Pending::get(self.try_slot(method, again)?, count))
    }

    pub(crate) fn deliver<'input, 'r, 'c>(
        &'c self,
        method: basic::Deliver<'input>,
        again: bool,
        route: delivery::Route<'r, 'c, 'b, 'd>,
    ) -> Result<pending::Pending<'r, 'c, 'b, 'd>, resource::Slot> {
        Ok(pending::Pending::delivery(
            self.try_slot(method, again)?,
            route,
        ))
    }

    pub(crate) fn accept<'input, 'r, 'c>(
        &'c self,
        method: basic::Return<'input>,
        route: returns::Vacant<'r, 'c, 'b, 'd>,
    ) -> Result<pending::Pending<'r, 'c, 'b, 'd>, resource::Slot> {
        let slot = self.returned.take().ok_or(resource::Slot::Returned)?;
        let slot = entry::Slot::bind(slot, self.wake, method.reply_code, &method.text);
        Ok(pending::Pending::returned(slot, route))
    }
}

const _: () = assert!(
    size_of::<Result<pending::Pending<'_, '_, '_, '_>, resource::Slot>>()
        == size_of::<Option<pending::Pending<'_, '_, '_, '_>>>()
);
const _: () = assert!(size_of::<Owners>() == 4 * size_of::<u32>());
