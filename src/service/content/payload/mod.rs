use o3::buffer::storage::Shared;
use std::{mem::size_of, num::NonZero};

use o3::buffer::pool::owners::Plain;
use o3::buffer::write::{Sink as _, consume};
use o3::buffer::{View, hold, pool, resident};
use o3::depot;
use o3::depot::arena::linked::{self, Iter};
use o3::mem::{Lease, quota};

use crate::failure::{self, wire};
use crate::service::content::{self, pending};

mod sealed;

pub(crate) enum Payload<'b, 'd> {
    Compact {
        cursor: pool::Limit<pool::Span<Plain>, ()>,
        budget: Lease<quota::Return<'b, (), NonZero<usize>>>,
    },
    Segments {
        remaining: usize,
        parts: Parts<'b, 'd>,
        budget: Option<Lease<quota::Return<'b, (), NonZero<usize>>>>,
    },
}

pub(crate) struct Parts<'b, 'd> {
    first: Option<Shared<hold::Owner<'d>>>,
    rest: linked::raw::Partition<'b, Shared<hold::Owner<'d>>>,
    resident: bool,
    fragments: u32,
}

#[derive(Clone, Copy)]
pub(super) struct Release {
    pub(super) bytes: usize,
    pub(super) resident: bool,
    pub(super) complete: bool,
    pub(super) fragments: u32,
}

fn release(
    budget: Option<&Lease<quota::Return<'_, (), NonZero<usize>>>>,
    resident: bool,
    complete: bool,
    count: u32,
) -> Release {
    Release {
        bytes: budget.map_or(0, |lease| lease.item().get()),
        resident,
        complete,
        fragments: count,
    }
}

impl<'b, 'd> Payload<'b, 'd> {
    pub(crate) fn new(
        compact: &'b pool::Pool,
        nodes: &'b depot::raw::Arena<Shared<hold::Owner<'d>>>,
        budget: Option<Lease<quota::Return<'b, (), NonZero<usize>>>>,
    ) -> Self {
        let (remain, budget) = match budget {
            Some(budget) => {
                let amount = budget.item().get();
                let cursor = pool::Limit::try_bind(compact, amount, ())
                    .ok()
                    .and_then(|limit| limit.acquire());
                match cursor {
                    Some(cursor) => return Self::Compact { cursor, budget },
                    None => (amount, Some(budget)),
                }
            }
            None => (0, None),
        };
        Self::Segments {
            remaining: remain,
            parts: Parts {
                first: None,
                rest: linked::raw::Partition::new(nodes),
                resident: false,
                fragments: 0,
            },
            budget,
        }
    }

    /// Retention preserves the selected length and ownership.
    pub(crate) fn store<V: hold::raw::Retain<'d>, const ID: u8>(
        &mut self,
        source: View<'_, V>,
        budget: &resident::Budget<'d, V::Payer>,
        policy: hold::Policy,
        store: &content::Store<'_, '_, '_, 'd, ID>,
    ) -> Result<(), pending::Error> {
        match self {
            Self::Compact { cursor, .. } => {
                cursor.write_slice(source.as_slice()).map_err(|error| {
                    failure::Error::Protocol(wire::Fault::ContentBodyOverflow(error))
                })?;
            }
            Self::Segments {
                remaining: count,
                parts,
                ..
            } => {
                let expected = source.as_slice().len();
                let left = *count;
                consume::Error::check(expected, left).map_err(|error| {
                    failure::Error::Protocol(wire::Fault::ContentBodyOverflow(error))
                })?;
                let Some(expected) = NonZero::new(expected) else {
                    return Ok(());
                };
                sealed::store(parts, source, expected, budget, policy, store)?;
                *count = left - expected.get();
            }
        }
        Ok(())
    }

    pub(super) fn release(&self) -> Release {
        match self {
            Self::Compact { cursor, budget } => {
                release(Some(budget), false, cursor.remaining() == 0, 0)
            }
            Self::Segments {
                remaining: left,
                parts,
                budget,
            } => release(budget.as_ref(), parts.resident, *left == 0, parts.fragments),
        }
    }
}

impl<'d> Payload<'_, 'd> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Compact { budget, .. } => budget.item().get(),
            Self::Segments { budget, .. } => budget.as_ref().map_or(0, |lease| lease.item().get()),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn as_slice(&self) -> Option<&[u8]> {
        match self {
            Self::Compact { cursor, .. } => Some(cursor.as_ref()),
            Self::Segments { parts, .. } if parts.rest.is_empty() => {
                Some(parts.first.as_ref().map_or(&[], |owner| owner.as_ref()))
            }
            Self::Segments { .. } => None,
        }
    }

    pub(crate) fn chunks<'a>(&'a self) -> Chunks<'a, 'd> {
        match self {
            Self::Compact { cursor, .. } => Chunks::Compact(Some(cursor.as_ref())),
            Self::Segments { parts, .. } => Chunks::Segments {
                first: parts.first.as_ref(),
                rest: parts.rest.iter(),
            },
        }
    }
}

pub(crate) enum Chunks<'a, 'd> {
    Compact(Option<&'a [u8]>),
    Segments {
        first: Option<&'a Shared<hold::Owner<'d>>>,
        rest: Iter<'a, Shared<hold::Owner<'d>>>,
    },
}

impl<'a> Iterator for Chunks<'a, '_> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Compact(first) => first.take(),
            Self::Segments { first, rest } => first
                .take()
                .or_else(|| rest.next())
                .map(|owner| owner.as_ref()),
        }
    }
}

const _: () = {
    assert!(size_of::<Release>() == 2 * size_of::<usize>());
    assert!(size_of::<Payload<'_, '_>>() == 10 * size_of::<usize>());
    assert!(size_of::<Chunks<'_, '_>>() == 3 * size_of::<usize>());
};
