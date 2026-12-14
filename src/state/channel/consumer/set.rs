use dope::core::driver::schedule::ready::wake;
use dope::core::driver::{self};
use o3::alloc;
use o3::depot::arena::linked;
use o3::depot::map::keyed::{linked::Table, pool::Owner as _};
use wake::store;

use crate::failure;
use crate::failure::wire::turn::Consumer;
use crate::failure::wire::{self, turn};
use crate::protocol::topology::records::consumer::Record;
use crate::protocol::topology::records::queue;
use crate::protocol::wire::text::resident;
use crate::protocol::wire::text::short;
use crate::service::content::pending::Lease;
use crate::state::channel::consumer::delivery::{Next, Store};
use crate::state::channel::consumer::replay;
use crate::state::channel::consumer::storage::registry::Registry;
use crate::state::channel::consumer::storage::slot::Slot;
use crate::state::channel::{self, consumer};
use std::num;

pub(crate) struct Set<'b, 'd, const ID: u8> {
    pub(super) wakes: store::Store<'d>,
    pub(crate) registry: Registry<'b, 'd, ID>,
}

impl<'b, 'd, const ID: u8> Set<'b, 'd, ID> {
    pub(crate) fn try_new(
        plan: consumer::Plan,
        driver: driver::Reference<'d>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            wakes: store::Store::new(driver),
            registry: Registry {
                table: Table::try_new(plan.resident)?,
            },
        })
    }

    pub(crate) fn close(&mut self) {
        for slot in self.registry.rows().slots(0) {
            let Some(entry) = self.registry.live_at(slot) else {
                continue;
            };
            self.wakes.wake_once(&entry.get().waker);
            entry.discard();
        }
    }

    #[must_use = "consumer removal can free a blocked route"]
    pub(crate) fn detach(
        &mut self,
        key: consumer::Key,
        store: &Store<'_, 'b, 'd>,
    ) -> channel::Freed {
        let Some(mut entry) = self.registry.live(key) else {
            return channel::Freed::Available;
        };
        let freed = store.drain(&mut entry.get_mut().queue);
        entry.discard();
        freed
    }

    pub(crate) fn rollback(&mut self, undo: Option<consumer::Rollback>) {
        let Some(undo) = undo else {
            return;
        };
        match undo {
            consumer::Rollback::New(key) => {
                let Some(entry) = self.registry.live(key) else {
                    return;
                };
                if entry.get().status == Consumer::Pending {
                    entry.discard();
                }
            }
            consumer::Rollback::Replay(key) => {
                let Some(mut entry) = self.registry.live(key) else {
                    return;
                };
                if entry.get().status == Consumer::Replaying {
                    entry.get_mut().status = Consumer::Recovering;
                }
            }
        }
    }

    pub(crate) fn forget_queue(
        &mut self,
        queue: Option<queue::Key<'d, ID>>,
        name: short::Short<'_>,
    ) {
        forget(&mut self.registry, queue, Some(name));
    }

    pub(crate) fn forget_key(&mut self, queue: queue::Key<'d, ID>) {
        forget(&mut self.registry, Some(queue), None);
    }

    pub(crate) fn disconnect(&mut self) {
        for slot in self.registry.rows().slots(0) {
            let Some(mut entry) = self.registry.live_at(slot) else {
                continue;
            };
            match entry.get().status {
                Consumer::Active => {
                    entry.get_mut().status = Consumer::Recovering;
                }
                Consumer::Untracked | Consumer::Replaying => {
                    let mut staged = entry.unindex();
                    staged.get_mut().status = Consumer::Canceled;
                    self.wakes.wake_once(&staged.get_mut().waker);
                    continue;
                }
                Consumer::Pending => {
                    entry.discard();
                    continue;
                }
                Consumer::Recovering | Consumer::Canceled | Consumer::Retiring => {}
            }
            self.wakes.wake_once(&entry.get_mut().waker);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.registry.table.pool().rows().is_empty()
    }

    pub(crate) fn has_replay(&self) -> bool {
        let rows = self.registry.rows();
        rows.slots(0).any(|slot| {
            rows.peek(slot).is_some_and(|found| {
                matches!(
                    found.1.status,
                    Consumer::Active | Consumer::Recovering | Consumer::Replaying
                )
            })
        })
    }

    pub(crate) fn next_replay(&self, after: Option<usize>) -> Option<replay::Item<'_, 'b, 'd, ID>> {
        let start = match after {
            Some(cursor) => cursor.checked_add(1)?,
            None => 0,
        };
        let start = u32::try_from(start).ok()?;
        let rows = self.registry.rows();
        rows.slots(start).find_map(|slot| {
            let (key, slot) = rows.peek(slot)?;
            (slot.status == Consumer::Recovering)
                .then(|| replay::Item::new(key.index() as usize, key, &slot.spec))
        })
    }

    pub(crate) fn snapshot(&self, key: consumer::Key) -> Option<(&Record<'b, 'd, ID>, u64)> {
        let slot = self.registry.rows().get(key)?;
        Some((&slot.spec, slot.buffered()))
    }

    pub(crate) fn tag(&self, key: consumer::Key) -> Option<short::Short<'_>> {
        self.registry.rows().get(key).map(Slot::tag)
    }

    pub(crate) fn retiree(
        &self,
        key: consumer::Key,
    ) -> Result<resident::Short<'b, 'd>, failure::Error<resident::Short<'b, 'd>>> {
        let rows = self.registry.rows();
        let Some(slot) = rows.get(key) else {
            return Err(failure::Error::Protocol(wire::Fault::ConsumerKey {
                expected: Some(num::NonZero::from(key)),
                actual: rows.actual(key).map(num::NonZero::from),
                step: turn::Step::Pending,
            }));
        };
        if slot.status != Consumer::Retiring {
            return Err(failure::Error::Protocol(wire::Fault::ConsumerPhase {
                consumer: num::NonZero::from(key),
                expected: turn::Consumer::Retiring,
                actual: slot.status,
            }));
        }
        slot.spec.try_tag().map_err(failure::Error::Retain)
    }

    pub(crate) fn next<'c>(
        &mut self,
        key: consumer::Key,
        wake: wake::Address<'d>,
        values: &Store<'c, 'b, 'd>,
    ) -> Next<'c, 'b, 'd> {
        let Some(mut entry) = self.registry.live(key) else {
            return Next::Closed;
        };
        let slot = entry.get_mut();
        match slot.status {
            Consumer::Active | Consumer::Untracked | Consumer::Canceled => {
                let (delivery, freed) = values.pop(&mut slot.queue);
                if let Some(delivery) = delivery {
                    return Next::Delivery { delivery, freed };
                }
                if slot.status == Consumer::Canceled {
                    return Next::Closed;
                }
                self.wakes.set(&slot.waker, wake);
                Next::Pending
            }
            Consumer::Recovering | Consumer::Pending | Consumer::Replaying => Next::Unavailable,
            Consumer::Retiring => Next::Closed,
        }
    }

    pub(crate) fn route<'c>(
        &mut self,
        vacant: linked::raw::Claim<'_, 'b, Lease<'c, 'b, 'd>>,
        value: Lease<'c, 'b, 'd>,
    ) {
        let tag = value.consumer_tag();
        let Some(mut entry) = self.registry.find(tag) else {
            return;
        };
        if !matches!(entry.get().status, Consumer::Active | Consumer::Untracked) {
            return;
        }
        let slot = entry.get_mut();
        vacant.publish(value, &mut slot.queue);
        self.wakes.wake_once(&slot.waker);
    }

    pub(crate) fn cancel(&mut self, tag: &str) {
        if let Some(entry) = self.registry.find(tag)
            && matches!(
                entry.get().status,
                Consumer::Active | Consumer::Untracked | Consumer::Recovering | Consumer::Replaying
            )
        {
            let mut entry = entry.unindex();
            let slot = entry.get_mut();
            slot.status = Consumer::Canceled;
            self.wakes.wake_once(&slot.waker);
        }
    }
}

fn forget<'b, 'd, const ID: u8>(
    set: &mut Registry<'b, 'd, ID>,
    key: Option<queue::Key<'d, ID>>,
    name: Option<short::Short<'_>>,
) {
    for slot in set.rows().slots(0) {
        let Some(mut entry) = set.live_at(slot) else {
            continue;
        };
        let spec = &entry.get().spec;
        let matches = match spec.key() {
            Some(queue) => key == Some(queue),
            None => name.is_some_and(|name| name.value() == spec.name().value()),
        };
        if !matches {
            continue;
        }
        match entry.get().status {
            Consumer::Active => {
                entry.get_mut().status = Consumer::Untracked;
            }
            Consumer::Recovering | Consumer::Replaying => {
                let mut staged = entry.unindex();
                staged.get_mut().status = Consumer::Canceled;
            }
            Consumer::Pending | Consumer::Untracked | Consumer::Canceled | Consumer::Retiring => {}
        }
    }
}
