use std::{cell, mem, num};

use o3::alloc;
use o3::depot::queue::round;

use crate::service::cancel::layout::Layout;
use crate::service::cancel::rounds::{Rounds, Seat};
use crate::service::cancel::{Lane, Plan, Queue};
use crate::state::channel::cancel::lanes;
use crate::state::channel::methods;
use crate::state::channels;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Active<'d, const ID: u8> {
    pub(crate) identity: num::NonZero<u64>,
    pub(crate) lease: channels::Lease<'d, ID>,
}

pub(crate) struct Registry<'d, const ID: u8> {
    rounds: Rounds<Active<'d, ID>>,
    layout: Layout,
    pub(in crate::service) cursor: cell::Cell<lanes::Kind>,
}

pub(crate) struct Retry<'a, 'd, const ID: u8> {
    owner: &'a Registry<'d, ID>,
    active: Active<'d, ID>,
}

impl<'d, const ID: u8> Retry<'_, 'd, ID> {
    pub(crate) fn lease(&self) -> channels::Lease<'d, ID> {
        self.active.lease
    }

    pub(crate) fn complete(self) {
        if let Some((_, head)) = self.owner.rounds.head(lanes::Kind::Control)
            && head == self.active
        {
            let _ = self.owner.rounds.next(lanes::Kind::Control);
        }
    }
}

impl<'d, const ID: u8> Registry<'d, ID> {
    pub(crate) fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            rounds: Rounds::try_new(plan.channels(), plan.layout().slots() as usize)?,
            layout: plan.layout(),
            cursor: cell::Cell::new(lanes::Kind::Reservation),
        })
    }

    pub(super) fn activate<'a, L: Lane<'d, ID>>(
        &'a self,
        ch: channels::Index<'_, ID>,
        slot: lanes::Slot<L>,
        lease: channels::Lease<'d, ID>,
        id: L::Identity,
    ) -> Result<Seat<'a, Active<'d, ID>>, round::Bounds> {
        let node = self.layout.offset(L::KIND, slot.raw())?;
        let active = Active {
            identity: id.into(),
            lease,
        };
        self.rounds.seat(ch.offset(), L::KIND, node, active)
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.rounds.head(lanes::Kind::Reservation).is_some()
            || self.rounds.head(lanes::Kind::Method).is_some()
            || self.rounds.head(lanes::Kind::Consumer).is_some()
            || self.rounds.head(lanes::Kind::Confirm).is_some()
            || self.rounds.head(lanes::Kind::Publish).is_some()
    }

    pub(crate) fn has_control(&self) -> bool {
        self.rounds.head(lanes::Kind::Control).is_some()
    }

    pub(in crate::service) fn control(&self) -> Option<Retry<'_, 'd, ID>> {
        let (_, active) = self.rounds.head(lanes::Kind::Control)?;
        Some(Retry {
            owner: self,
            active,
        })
    }

    pub(crate) fn retry(
        &self,
        index: channels::Index<'_, ID>,
        lease: channels::Lease<'d, ID>,
        method: methods::MethodKey,
    ) -> Result<(), round::Bounds> {
        let seat = self.activate(index, lanes::Slot::<lanes::Control>::ZERO, lease, method)?;
        if let Some(active) = seat.get() {
            seat.raise(active);
        }
        Ok(())
    }

    pub(crate) fn lane(
        &self,
        ch: channels::Index<'_, ID>,
        kind: lanes::Kind,
    ) -> Result<Queue<'_, Active<'d, ID>>, round::Bounds> {
        self.rounds.lane(ch.offset(), kind)
    }

    pub(crate) fn next(&self, kind: lanes::Kind) -> Option<Active<'d, ID>> {
        self.rounds.next(kind)
    }

    pub(in crate::service) const fn advance(kind: lanes::Kind) -> lanes::Kind {
        match kind {
            lanes::Kind::Reservation => lanes::Kind::Method,
            lanes::Kind::Method => lanes::Kind::Consumer,
            lanes::Kind::Consumer => lanes::Kind::Confirm,
            lanes::Kind::Confirm => lanes::Kind::Publish,
            lanes::Kind::Publish => lanes::Kind::Control,
            lanes::Kind::Control => lanes::Kind::Reservation,
        }
    }
}

const _: () = assert!(mem::size_of::<Active<'static, 0>>() == 2 * mem::size_of::<u64>());
