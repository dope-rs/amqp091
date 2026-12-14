use std::num;

use publish::{confirms, streams};

use crate::failure;
use crate::state::channel::{self, consumer, methods, publish};

pub mod lanes;

pub(crate) enum Outcome {
    Reservation,
    Method(Result<methods::DetachResult, failure::Error>),
    Consumer(consumer::Key),
    Confirm,
    Publish,
}

pub(crate) struct Access<'a, 'c, 'b, 'd, const ID: u8> {
    pub(super) control: &'a mut channel::Control,
    pub(super) methods: &'a mut methods::Methods<'c, 'b, 'd, ID>,
    pub(super) consumers: &'a mut consumer::Set<'b, 'd, ID>,
    pub(super) confirm: &'a mut confirms::Ledger<'c, 'b, 'd>,
    pub(super) publishing: &'a mut streams::Flight,
}

impl<const ID: u8> Access<'_, '_, '_, '_, ID> {
    pub(crate) fn reap(&mut self, kind: lanes::Kind, id: num::NonZero<u64>) -> Option<Outcome> {
        match kind {
            lanes::Kind::Reservation => Some(Outcome::Reservation),
            lanes::Kind::Control => None,
            lanes::Kind::Method => Some(Outcome::Method(self.methods.reap(
                &mut self.control.phase,
                self.publishing.is_active(),
                id,
            ))),
            lanes::Kind::Consumer => self
                .consumers
                .registry
                .rows()
                .cancel_key(id)
                .map(Outcome::Consumer),
            lanes::Kind::Confirm => match self.confirm.reap(id) {
                confirms::Reap::Stale => None,
                confirms::Reap::Applied => Some(Outcome::Confirm),
            },
            lanes::Kind::Publish => {
                let key = streams::Key::new(id);
                self.publishing.get(key)?.finish();
                Some(Outcome::Publish)
            }
        }
    }
}
