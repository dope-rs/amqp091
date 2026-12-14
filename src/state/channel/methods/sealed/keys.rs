use std::num;

use o3::depot::arena::slab::key;

use crate::failure::wire::turn::Request;

#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct MethodKey(key::Handle<Request>);

impl MethodKey {
    pub(in crate::state::channel::methods) const fn from_raw(raw: key::Handle<Request>) -> Self {
        Self(raw)
    }

    pub(crate) const fn raw(self) -> key::Handle<Request> {
        self.0
    }

    pub(crate) const fn index(self) -> u32 {
        self.0.index()
    }
}

impl From<MethodKey> for num::NonZero<u64> {
    fn from(value: MethodKey) -> Self {
        value.0.parts().into_raw()
    }
}
