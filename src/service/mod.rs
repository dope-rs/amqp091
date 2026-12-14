use std::{cell::Cell, mem, num};

use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::settings::{self, claim, errors};
use dope::manifold::client::session::ingress;
use o3::alloc;
use o3::base::time::Positive;
use o3::buffer::{pool::Cursor, resident, storage};
use o3::depot::arena::pool;
use o3::depot::{Bounds, capacity, queue::resident::Error};

use crate::config;
use crate::state::channels;

pub mod app;
pub mod cancel;
pub(crate) mod content;
mod logic;
mod method;
mod plan;
mod port;
mod runtime;

pub use logic::Logic;
pub use port::Port;
pub(crate) use port::{Coord, Domain, EpochAccess, Waiters};

type Path<const ID: u8> = <KeyTag<ID> as Identity>::Path;
type Frame = storage::Tagged<Cursor, Option<pool::raw::Peer<Cell<bool>>>>;
type Budget<'d, const ID: u8> = resident::Budget<'d, Path<ID>>;
type Ingress<'d, const ID: u8> = ingress::Plan<ingress::In<'d, Path<ID>>>;

#[derive(Clone, Copy, Debug)]
pub enum Build {
    Allocation(alloc::Error),
    Compact(alloc::Exhausted),
    Control(alloc::Exhausted),
    Regular(alloc::Exhausted),
    Resident(resident::Reuse),
    WaitEntries(alloc::Error),
    WakeCapacity(capacity::Error),
    WakeExhausted(alloc::Exhausted),
    WakeOverflow(alloc::Overflow),
    WakeLane(Bounds<usize, num::NonZero<u32>>),
    WakeIndex(num::TryFromIntError),
}

const _: () = assert!(mem::size_of::<Build>() == 4 * mem::size_of::<usize>());

impl From<Error> for Build {
    fn from(error: Error) -> Self {
        match error {
            Error::Capacity(error) => Self::WakeCapacity(error),
            Error::Exhausted(error) => Self::WakeExhausted(error),
            Error::Overflow(error) => Self::WakeOverflow(error),
        }
    }
}

impl From<channels::Error> for Build {
    fn from(error: channels::Error) -> Self {
        match error {
            channels::Error::Allocation(error) => Self::Allocation(error),
            channels::Error::Lane(error) => Self::WakeLane(error),
            channels::Error::Index(error) => Self::WakeIndex(error),
        }
    }
}

/// Validated AMQP storage and connector plan.
pub struct Spec<const ID: u8 = 0> {
    config: config::Config,
    plan: plan::Plan,
    max_age: Option<Positive>,
}

#[derive(Default)]
pub struct Domains {
    content: resident::Domain,
    topology: resident::Domain,
}

impl<const ID: u8> settings::Resource for Spec<ID> {
    type Domains = Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        Ok(needs)
    }
}

impl<const ID: u8> Spec<ID> {
    /// `waits` bounds the admission queue and each connection wake set separately.
    /// Requests waiting for input readiness share the flow wake set with flow
    /// and unblocked observers; exhaustion returns `failure::Error::Fanout(Full)`.
    pub fn try_new(
        config: config::Config,
        capacity: usize,
        waits: usize,
    ) -> Result<Self, crate::failure::Error> {
        let plan = plan::Plan::try_new(&config, capacity, waits)?;
        Ok(Self {
            config,
            plan,
            max_age: None,
        })
    }

    #[must_use]
    pub const fn with_age(mut self, age: Positive) -> Self {
        self.max_age = Some(age);
        self
    }
}
