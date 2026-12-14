use std::ops;

use o3::buffer::storage::text::packed;

use o3::depot::arena::pool::{self, shared};

use crate::protocol::wire::{
    Fingerprint,
    text::resident::Identity,
    text::short::{self, Short},
};

pub(super) mod exact;

#[derive(Debug)]
pub(super) struct Inline {
    pub(super) value: packed::Inline<255>,
    pub(super) hash: u64,
}

impl Default for Inline {
    fn default() -> Self {
        Self {
            value: packed::Inline::EMPTY,
            hash: Fingerprint::new().get(),
        }
    }
}

impl Inline {
    fn initialize(&mut self, value: Short<'_>, hash: u64) {
        self.value.assign(value.bounded());
        self.hash = hash;
    }
}

#[repr(transparent)]
pub(crate) struct Name<'d>(Identity<'d>);

impl<'d> Name<'d> {
    pub(crate) fn as_name(&self) -> short::Name<'_> {
        short::Name::record(Short::from(&self.0))
    }

    pub(crate) fn try_writer(name: &mut Option<Self>) -> Option<Writer<'d>> {
        let Self(Identity(lease)) = name.take()?;
        match lease.try_unique() {
            Ok(unique) => Some(Writer(unique)),
            Err(shared) => {
                *name = Some(Self(Identity(shared)));
                None
            }
        }
    }
}

impl<'d> ops::Deref for Name<'d> {
    type Target = Identity<'d>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[must_use = "an identity writer must be committed, restored, or released"]
#[repr(transparent)]
pub(crate) struct Writer<'d>(
    pub(super) pool::raw::Unique<'d, shared::Resident<Inline>, shared::Initialized>,
);

impl<'d> Writer<'d> {
    pub(crate) fn commit_pair(
        mut self,
        value: Short<'_>,
        hash: u64,
    ) -> (Identity<'d>, Identity<'d>) {
        self.0.initialize(value, hash);
        let (first, second) = self.0.freeze_pair();
        (Identity(first), Identity(second))
    }

    pub(crate) fn commit_name(self, value: short::Name<'_>, hash: u64) -> (Name<'d>, Identity<'d>) {
        let (stored, name) = self.commit_pair(value.into(), hash);
        (Name(stored), name)
    }

    pub(crate) fn commit(mut self, value: Short<'_>, hash: u64) -> Identity<'d> {
        self.0.initialize(value, hash);
        let lease = self.0.freeze();
        Identity(lease)
    }

    pub(crate) fn restore(self) -> Name<'d> {
        let lease = self.0.freeze();
        Name(Identity(lease))
    }

    pub(crate) fn hash(&self) -> u64 {
        self.0.hash
    }
}
