use std::{mem::MaybeUninit, num::NonZero};

use o3::buffer::storage::Shared;
use o3::buffer::{Residency as _, View, hold, resident};
use o3::mem::slot;

use crate::failure::{self, wire};
use crate::service::content::payload::Parts;
use crate::service::content::{Store, pending};

pub(super) fn store<'d, V: hold::raw::Retain<'d>, const ID: u8>(
    parts: &mut Parts<'_, 'd>,
    source: View<'_, V>,
    expected: NonZero<usize>,
    budget: &resident::Budget<'d, V::Payer>,
    policy: hold::Policy,
    store: &Store<'_, '_, '_, 'd, ID>,
) -> Result<(), pending::Error> {
    let tail = if parts.first.is_some() {
        Some(parts.rest.vacant().ok_or_else(|| store.wait.fragment())?)
    } else {
        None
    };
    let share = policy.can_share(expected, &source);
    let demand = if share {
        expected.get().max(source.resident())
    } else {
        expected.get()
    };
    let capacity = budget.capacity();
    if demand > capacity {
        let error = wire::Capacity::InboundContent {
            attempted: demand,
            capacity,
        };
        return Err(pending::Error::Failure(failure::Error::Capacity(error)));
    }
    let mut place = MaybeUninit::<Shared<hold::Owner<'d>>>::uninit();
    let out = slot::Vacant::new(&mut place);
    let retained = if share {
        V::try_retain(source, *budget, out)
    } else {
        V::try_copy(source, *budget, out)
    };
    let chunk = retained
        .map_err(|error| store.admission(wire::Allocation::Content, error))?
        .into_inner();
    parts.resident |= chunk.resident() != 0;
    match tail {
        None => parts.first = Some(chunk),
        Some(node) => {
            node.append(chunk);
            parts.fragments += 1;
        }
    }
    Ok(())
}
