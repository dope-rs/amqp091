use std::{cell, mem, num};

use dope::core::driver;
use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule::ready;
use dope::manifold::client::conn;
use dope::net::link::egress::lane;
use o3::alloc;
use o3::base::num::Epoch;
use o3::buffer::{self, resident};
use o3::depot::capacity;
use o3::depot::queue::round::{self, values};
use o3::mem::{credit, quota};

use crate::failure::{self, wire};
use crate::service::content::pending;
use crate::service::content::wait::release::Release;
use crate::service::content::wait::resource::{self, Resource};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Waiting<'d> {
    target: ready::Retained<'d>,
    generation: Epoch,
    kind: Option<resource::Kind>,
    index: u32,
    demand: num::NonZero<usize>,
}

pub(in crate::service::content::wait) struct Store<'d> {
    owner: driver::Reference<'d>,
    body: quota::Ledger,
    completed_body: cell::Cell<usize>,
    fragments: capacity::Count,
    ready: cell::Cell<u32>,
    owners: cell::Cell<u32>,
    resident: resident::Budget<'d>,
    waits: values::Values<Waiting<'d>, { resource::Kind::COUNT }, { resource::Kind::COUNT }>,
}

impl<'d> Store<'d> {
    pub(in crate::service::content::wait) fn try_new(
        capacity: lane::Capacity,
        frags: capacity::Count,
        resident: resident::Budget<'d>,
        owner: driver::Reference<'d>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            owner,
            body: quota::Ledger::new(resident.capacity()),
            completed_body: cell::Cell::new(0),
            fragments: frags,
            ready: cell::Cell::new(0),
            owners: cell::Cell::new(0),
            resident,
            waits: values::Values::try_fixed(capacity.count().get())?,
        })
    }

    pub(in crate::service::content::wait) const fn body(&self) -> &quota::Ledger {
        &self.body
    }

    pub(in crate::service::content::wait) fn complete(
        &self,
        body: usize,
        frags: u32,
        resident: bool,
    ) {
        self.completed_body.set(self.completed_body.get() + body);
        self.ready.set(self.ready.get() + frags);
        self.owners.set(self.owners.get() + u32::from(resident));
    }

    pub(in crate::service::content::wait) fn body_full(
        &self,
        error: credit::Error,
    ) -> pending::Error {
        let (need, spare) = error.into_parts();
        let max = self.resident.capacity();
        if need.get() > max {
            return pending::Error::Failure(failure::Error::MessageTooLarge {
                size: need.get() as u64,
                max,
            });
        }
        if need.get() - spare <= self.completed_body.get() {
            pending::Error::Retry(Resource::Body(error))
        } else {
            pending::Error::Failure(failure::Error::Capacity(wire::Capacity::BodyBudget(error)))
        }
    }

    pub(in crate::service::content::wait) fn can_release(&self) -> bool {
        self.owners.get() != 0
    }

    pub(in crate::service::content::wait) fn fragment(&self) -> pending::Error {
        if self.ready.get() == 0 {
            pending::Error::Failure(failure::Error::Capacity(wire::Capacity::BodyFragments {
                capacity: self.fragments,
            }))
        } else {
            pending::Error::Retry(Resource::Fragment)
        }
    }

    pub(in crate::service::content::wait) fn register<const ID: u8>(
        &self,
        lane: conn::Lane<'d, KeyTag<ID>>,
        epoch: Epoch,
        resource: Resource,
        target: ready::Target<'d>,
    ) -> Result<(), round::Bounds> {
        let index = lane.slot().index().get() as usize;
        let slot = self.waits.try_slot(index)?;
        let demand = match resource {
            Resource::Body(error) | Resource::Resident(error) | Resource::Staging(error) => {
                error.into_parts().0
            }
            Resource::Delivery | Resource::Returned | Resource::Fragment | Resource::Route => {
                num::NonZero::<usize>::MIN
            }
        };
        let waiting = Waiting {
            target: target.key(),
            generation: epoch,
            kind: resource.kind(),
            index: index as u32,
            demand,
        };
        if slot.get() == Some(waiting) {
            return Ok(());
        }
        match waiting.kind {
            Some(kind) => slot.lane(kind.index()).push(waiting),
            None => slot.write(waiting),
        }
        Ok(())
    }

    pub(in crate::service::content::wait) fn cancel<const ID: u8>(
        &self,
        lane: conn::Lane<'d, KeyTag<ID>>,
        epoch: Epoch,
    ) -> Result<(), round::Bounds> {
        let index = lane.slot().index().get() as usize;
        let slot = self.waits.try_slot(index)?;
        let Some(waiting) = slot.get() else {
            return Ok(());
        };
        if waiting.generation != epoch {
            return Ok(());
        }
        let _ = slot.take();
        Ok(())
    }

    pub(in crate::service::content::wait) fn wake_route<const ID: u8>(
        &self,
        lane: conn::Lane<'d, KeyTag<ID>>,
        epoch: Epoch,
    ) -> Result<(), round::Bounds> {
        let index = lane.slot().index().get() as usize;
        let slot = self.waits.try_slot(index)?;
        let Some(waiting) = slot.get() else {
            return Ok(());
        };
        if waiting.generation != epoch || waiting.kind.is_some() {
            return Ok(());
        }
        let _ = slot.take();
        waiting.target.wake(self.owner);
        Ok(())
    }

    pub(in crate::service::content::wait) fn released(&self, release: Release) {
        if release.complete {
            self.completed_body
                .set(self.completed_body.get() - release.body);
            self.ready.set(self.ready.get() - release.fragments);
            self.owners
                .set(self.owners.get() - u32::from(release.resident));
        }
        if let Some(entry) = release.entry
            && let Some(target) = self.take_one(entry.kind())
        {
            target.wake(self.owner);
        }
        if release.body != 0 {
            let free = self.body.remaining();
            self.wake(resource::Kind::Body, free);
        }
        if release.resident {
            while let Some(target) = self.take_one(resource::Kind::Staging) {
                target.wake(self.owner);
            }
            if self.owners.get() == 0 {
                while let Some(target) = self.take_one(resource::Kind::Resident) {
                    target.wake(self.owner);
                }
            } else {
                self.wake(
                    resource::Kind::Resident,
                    buffer::raw::Policy::available(self.resident),
                );
            }
        }
        for _ in 0..release.fragments {
            let Some(target) = self.take_one(resource::Kind::Fragment) else {
                break;
            };
            target.wake(self.owner);
        }
    }

    fn take_one(&self, kind: resource::Kind) -> Option<ready::Retained<'d>> {
        let waiting = self.waits.lane(kind.index()).pop_front()?;
        Some(waiting.target)
    }

    fn wake(&self, kind: resource::Kind, mut free: usize) {
        while let Some((target, left)) = self.take_fit(kind, free) {
            target.wake(self.owner);
            free = left;
        }
    }

    fn take_fit(&self, kind: resource::Kind, free: usize) -> Option<(ready::Retained<'d>, usize)> {
        let queue = self.waits.lane(kind.index());
        let first = queue.front()?.index;
        loop {
            let waiting = queue.pop_front()?;
            let demand = waiting.demand.get();
            if demand <= free {
                return Some((waiting.target, free - demand));
            }
            self.waits
                .try_slot(waiting.index as usize)
                .ok()?
                .lane(kind.index())
                .push(waiting);
            if queue.front()?.index == first {
                return None;
            }
        }
    }
}

const _: () = assert!(mem::size_of::<Epoch>() == mem::size_of::<usize>());
const _: () = assert!(mem::align_of::<Epoch>() == mem::align_of::<usize>());
const _: () = assert!(mem::size_of::<Waiting<'static>>() == 4 * mem::size_of::<usize>());
const _: () =
    assert!(mem::size_of::<Option<Waiting<'static>>>() == mem::size_of::<Waiting<'static>>());
