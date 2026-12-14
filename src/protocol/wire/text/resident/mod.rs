use std::hash::{Hash, Hasher};
use std::mem;

use o3::alloc;
use o3::depot::arena::pool::{self, recycle, shared};
use o3::depot::capacity;
use o3::mem::rc;
pub use short::Short;

use crate::protocol::wire::text::short::Buf;

mod sealed;
use sealed::Inline;
pub use sealed::exact::Exact;
pub(crate) use sealed::{Name, Writer};
mod short;

#[repr(transparent)]
pub(crate) struct Pool(recycle::Store<shared::Resident<Inline>>);

#[must_use = "dropping the final identity lease recycles its slot"]
#[derive(Debug)]
#[repr(transparent)]
pub struct Identity<'d>(pool::raw::Shared<'d, Inline>);

impl Pool {
    pub(crate) fn try_new(cap: capacity::Count) -> Result<Self, alloc::Error> {
        recycle::Store::try_new(cap).map(Self)
    }

    pub(crate) fn try_writer(&self) -> Option<Writer<'_>> {
        let vacancy = self.0.vacancies().vacancy()?;
        Some(Writer(vacancy.reserve().begin(Inline::default())))
    }
}

impl Identity<'_> {
    pub(crate) fn hash(&self) -> u64 {
        self.0.hash
    }

    pub fn as_str(&self) -> &str {
        self.0.value.as_str()
    }
}

impl Identity<'_> {
    pub(crate) fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self(self.0.try_clone()?))
    }
}

impl PartialEq for Identity<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl PartialEq<Buf> for Identity<'_> {
    fn eq(&self, other: &Buf) -> bool {
        self.as_str() == other.as_ref()
    }
}

impl PartialEq<Exact<'_>> for Identity<'_> {
    fn eq(&self, other: &Exact<'_>) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for Identity<'_> {}

impl Hash for Identity<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

const _: () = {
    assert!(mem::size_of::<Inline>() == 33 * mem::size_of::<u64>());
    assert!(mem::size_of::<Pool>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Writer<'_>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Identity<'_>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Identity<'_>>>() == mem::size_of::<usize>());
};
