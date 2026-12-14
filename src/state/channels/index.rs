use std::{marker, num};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Index<'c, const ID: u8>(
    num::NonZero<u16>,
    marker::PhantomData<fn(&'c ()) -> &'c ()>,
);

impl<'c, const ID: u8> Index<'c, ID> {
    pub(super) const fn new(position: num::NonZero<u16>) -> Self {
        Self(position, marker::PhantomData)
    }

    pub(crate) const fn offset(self) -> u16 {
        self.0.get() - 1
    }

    pub(super) fn positions(
        previous: Option<Self>,
        slots: u16,
    ) -> impl Iterator<Item = num::NonZero<u16>> {
        let start = previous.map_or(0, |index| index.0.get());
        (start..slots).map(|offset| num::NonZero::<u16>::MIN.saturating_add(offset))
    }
}

const _: () = {
    assert!(size_of::<Index<'static, 0>>() == size_of::<num::NonZero<u16>>());
    assert!(size_of::<Option<Index<'static, 0>>>() == size_of::<num::NonZero<u16>>());
};
