use o3::depot::queue::round;
use o3::mem::Return;

use crate::service::Coord;
use crate::service::cancel::{Lane, registry, rounds};
use crate::state::channel::cancel::lanes;
use crate::state::channels;

#[must_use = "an exact cancellation ticket must be retained or used"]
pub(crate) struct Ticket<'a, 'd, L: Lane<'d, ID>, const ID: u8> {
    seat: rounds::Seat<'a, registry::Active<'d, ID>>,
    identity: L::Identity,
}

impl<'d, L: Lane<'d, ID>, const ID: u8> Return for Ticket<'_, 'd, L, ID> {
    type Item = ();

    fn return_item(self, (): Self::Item) {
        self.cancel();
    }
}

impl<'a, 'd, L: Lane<'d, ID>, const ID: u8> Ticket<'a, 'd, L, ID> {
    pub(crate) fn try_new(
        owner: &'a Coord<'d, ID>,
        index: channels::Index<'_, ID>,
        lease: channels::Lease<'d, ID>,
        slot: lanes::Slot<L>,
        identity: L::Identity,
    ) -> Result<Self, round::Bounds> {
        let seat = owner.cancellations.activate(index, slot, lease, identity)?;
        Ok(Self { seat, identity })
    }

    pub(crate) const fn identity(&self) -> L::Identity {
        self.identity
    }

    fn held(&self) -> Option<registry::Active<'d, ID>> {
        self.seat
            .get()
            .filter(|active| active.identity == self.identity.into())
    }

    pub(crate) fn complete(&self) {
        if self.held().is_some() {
            self.seat.take();
        }
    }

    pub(crate) fn cancel(&self) {
        if let Some(active) = self.held() {
            self.seat.raise(active);
        }
    }
}
