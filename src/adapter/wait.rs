use dope::core::driver::schedule::ready::wake;
use dope::core::driver::schedule::ready::wake::{fanout, queue};
use o3::depot::queue::resident::fifo;

use crate::{failure, permits, service};

/// Owns exactly one wait domain. Input readiness publishes to subscribers;
/// resource availability wakes one queued operation to retry admission.
pub(in crate::adapter) enum Wait<'o, 'c: 'o, 'd: 'c> {
    Credit(queue::Registration<'o, 'd, fifo::Scope<'c>>),
    Input(fanout::Registration<'o, 'd>),
}

impl<'o, 'c, 'd> Wait<'o, 'c, 'd> {
    pub(in crate::adapter) const fn new() -> Self {
        Self::Credit(queue::Registration::new())
    }

    pub(in crate::adapter) fn credit(
        &mut self,
    ) -> &mut queue::Registration<'o, 'd, fifo::Scope<'c>> {
        loop {
            match self {
                Self::Credit(credit) => return credit,
                Self::Input(_) => *self = Self::new(),
            }
        }
    }

    pub(in crate::adapter) fn clear(&mut self) {
        *self = Self::new();
    }

    pub(in crate::adapter) fn cancel(&mut self, permits: &permits::Registry<'c, 'd>) {
        match self {
            Self::Credit(credit) => permits.cancel(credit),
            Self::Input(input) => input.clear(),
        }
    }

    pub(in crate::adapter) fn input(
        &mut self,
        permits: &'o permits::Registry<'c, 'd>,
        waiters: &'o service::Waiters<'d>,
        wake: &wake::Address<'d>,
    ) -> Result<(), failure::Error> {
        loop {
            match self {
                Self::Input(input) => return waiters.watch_flow(input, wake),
                Self::Credit(credit) => {
                    permits.cancel(credit);
                    *self = Self::Input(fanout::Registration::new());
                }
            }
        }
    }
}

const _: () = assert!(
    std::mem::size_of::<Wait<'static, 'static, 'static>>() == 3 * std::mem::size_of::<usize>()
);
