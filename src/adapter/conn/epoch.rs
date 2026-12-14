use std::mem;

use crate::RouteId;

/// Invariant driver- and route-branded transport generation.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Epoch<'d, const ID: u8> {
    raw: RouteId<'d, ID>,
}

impl<'d, const ID: u8> Epoch<'d, ID> {
    pub(in crate::adapter) const fn from_raw(raw: RouteId<'d, ID>) -> Self {
        Self { raw }
    }

    pub(in crate::adapter) const fn raw(self) -> RouteId<'d, ID> {
        self.raw
    }
}

const _: () = assert!(mem::size_of::<Epoch<'static, 0>>() == mem::size_of::<RouteId<'static, 0>>());
const _: () =
    assert!(mem::align_of::<Epoch<'static, 0>>() == mem::align_of::<RouteId<'static, 0>>());
