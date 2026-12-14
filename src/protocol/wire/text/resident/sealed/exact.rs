use std::{
    hash::{Hash, Hasher},
    mem,
};

use o3::buffer::{
    resident,
    storage::{Str, text::Fields},
};
use o3::mem::rc;

use crate::failure::{self, wire};
use crate::protocol::wire::text::{
    resident::Identity,
    short::{Buf, Short},
};

#[doc(hidden)]
#[derive(Debug)]
#[repr(transparent)]
pub struct Exact<'d>(Str<resident::Exact<'d>>);

impl<'d> Exact<'d> {
    pub(crate) fn try_copy(
        value: Short<'_>,
        target: wire::Allocation,
        budget: &resident::Budget<'d>,
    ) -> Result<Self, failure::Error> {
        Fields::new([value.bounded()])
            .try_copy(*budget)
            .map(Self)
            .map_err(|error| failure::Error::resident(target, error.into()))
    }

    pub(crate) fn from_owned(value: Buf) -> Self {
        Self(value.0.into())
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub(crate) fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self(self.0.try_clone()?))
    }
}

impl PartialEq for Exact<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl PartialEq<Identity<'_>> for Exact<'_> {
    fn eq(&self, other: &Identity<'_>) -> bool {
        self.as_str() == other.as_str()
    }
}

impl PartialEq<Buf> for Exact<'_> {
    fn eq(&self, other: &Buf) -> bool {
        self.as_str() == other.as_ref()
    }
}

impl Eq for Exact<'_> {}

impl Hash for Exact<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

const _: () = assert!(mem::size_of::<Exact<'_>>() == mem::size_of::<resident::Exact<'_>>());
