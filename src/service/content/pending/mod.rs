use std::{mem, num};

use o3::buffer::{View, hold, resident};
use o3::mem::slot;

use crate::failure::{self, wire};
use crate::message::content::{DeliveryText, ReturnText};
use crate::protocol::wire::content::Draft;
use crate::service::content::wait::resource;
use crate::service::content::{entry, payload};
use crate::state::channel::consumer::delivery;
use crate::state::channel::returns;

pub(crate) mod sealed;

pub(crate) use sealed::Lease;

pub(crate) trait Schema: Sized + Unpin {
    type Header: Unpin;
    const EMPTY: Self::Header;
    const ENTRY: resource::Entry;
}

impl Schema for DeliveryText {
    type Header = (num::NonZero<u64>, bool);
    const EMPTY: Self::Header = (num::NonZero::<u64>::MIN, false);
    const ENTRY: resource::Entry = resource::Entry::Delivery;
}

impl Schema for ReturnText {
    type Header = u16;
    const EMPTY: Self::Header = 0;
    const ENTRY: resource::Entry = resource::Entry::Returned;
}

pub(crate) enum Error {
    Retry(resource::Resource),
    Failure(failure::Error),
}

#[repr(C, u8)]
enum Route<'r, 'c, 'b, 'd> {
    Delivery(entry::Slot<'c, 'b, 'd>, delivery::Route<'r, 'c, 'b, 'd>),
    Get(entry::Slot<'c, 'b, 'd>, u32),
    Returned(
        entry::Slot<'c, 'b, 'd, ReturnText>,
        returns::Vacant<'r, 'c, 'b, 'd>,
    ),
    Push(entry::Active<'c, 'b, 'd>, delivery::Route<'r, 'c, 'b, 'd>),
    Pull(entry::Active<'c, 'b, 'd>, u32),
    Return(
        entry::Active<'c, 'b, 'd, ReturnText>,
        returns::Vacant<'r, 'c, 'b, 'd>,
    ),
}

impl From<failure::Error> for Error {
    fn from(error: failure::Error) -> Self {
        Self::Failure(error)
    }
}

impl From<resource::Slot> for Error {
    fn from(slot: resource::Slot) -> Self {
        Self::Retry(slot.into())
    }
}

pub(crate) struct Pending<'r, 'c, 'b, 'd>(Route<'r, 'c, 'b, 'd>);

impl<'r, 'c, 'b, 'd> Pending<'r, 'c, 'b, 'd> {
    pub(super) fn get(slot: entry::Slot<'c, 'b, 'd>, count: u32) -> Self {
        Self(Route::Get(slot, count))
    }

    pub(super) fn delivery(
        slot: entry::Slot<'c, 'b, 'd>,
        route: delivery::Route<'r, 'c, 'b, 'd>,
    ) -> Self {
        Self(Route::Delivery(slot, route))
    }

    pub(super) fn returned(
        slot: entry::Slot<'c, 'b, 'd, ReturnText>,
        route: returns::Vacant<'r, 'c, 'b, 'd>,
    ) -> Self {
        Self(Route::Returned(slot, route))
    }

    pub(crate) fn bind<'a, const ID: u8>(
        pending: slot::Occupied<'a, Self, (), slot::Tagged>,
        draft: Draft<'_, 'd>,
        maximum: usize,
        store: &super::Store<'r, 'c, 'b, 'd, ID>,
    ) -> Result<slot::Occupied<'a, Self, (), slot::Tagged>, Error> {
        let size = draft.body_size();
        if size > maximum as u64 {
            return Err(Error::Failure(failure::Error::MessageTooLarge {
                size,
                max: maximum,
            }));
        }
        let (Self(route), place) = pending.take();
        let active = match route {
            Route::Delivery(slot, route) => match Self::prepare(draft, size, store) {
                Ok(value) => Route::Push(slot.fill(value), route),
                Err(error) => {
                    place.insert(Self::delivery(slot, route));
                    return Err(error);
                }
            },
            Route::Get(slot, count) => match Self::prepare(draft, size, store) {
                Ok(value) => Route::Pull(slot.fill(value), count),
                Err(error) => {
                    place.insert(Self::get(slot, count));
                    return Err(error);
                }
            },
            Route::Returned(slot, route) => match Self::prepare(draft, size, store) {
                Ok(value) => Route::Return(slot.fill(value), route),
                Err(error) => {
                    place.insert(Self::returned(slot, route));
                    return Err(error);
                }
            },
            bound => {
                place.insert(Self(bound));
                return Err(Error::Failure(failure::Error::Protocol(
                    wire::Fault::ContentHeaderDuplicate {
                        properties: true,
                        body: true,
                    },
                )));
            }
        };
        Ok(place.insert(Self(active)))
    }

    fn prepare<const ID: u8>(
        draft: Draft<'_, 'd>,
        size: u64,
        store: &super::Store<'r, 'c, 'b, 'd, ID>,
    ) -> Result<entry::Content<'b, 'd>, Error> {
        let lease = match num::NonZero::<usize>::new(size as usize) {
            Some(demand) => Some(
                store
                    .budget()
                    .try_acquire(demand)
                    .map_err(|error| store.wait.body_full(error))?,
            ),
            None => None,
        };
        let pool = store.pool();
        let body = payload::Payload::new(pool.compact, pool.fragments, lease);
        let props = match store.compact(draft.into_state()) {
            Ok(props) => props,
            Err(error) => {
                store.discard(body);
                return Err(error);
            }
        };
        let resident = !props.is_empty();
        Ok(entry::Content {
            properties: props,
            resident,
            body,
        })
    }

    pub(crate) fn is_bound(&self) -> bool {
        matches!(
            self.0,
            Route::Push(..) | Route::Pull(..) | Route::Return(..)
        )
    }

    pub(crate) fn body<S: hold::raw::Retain<'d>, const ID: u8>(
        &mut self,
        source: View<'_, S>,
        budget: &resident::Budget<'d, S::Payer>,
        policy: hold::Policy,
        store: &super::Store<'r, 'c, 'b, 'd, ID>,
    ) -> Result<(), Error> {
        let content = match &mut self.0 {
            Route::Push(slot, _) | Route::Pull(slot, _) => slot.get_mut(),
            Route::Return(slot, _) => slot.get_mut(),
            _ => {
                return Err(Error::Failure(failure::Error::Protocol(
                    wire::Fault::ContentBodyUnbound {
                        actual: source.as_slice().len(),
                    },
                )));
            }
        };
        content.body.store(source, budget, policy, store)
    }
}

const _: () = assert!(mem::size_of::<Pending<'_, '_, '_, '_>>() == 4 * mem::size_of::<usize>());
