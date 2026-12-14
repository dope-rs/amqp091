use std::marker;

use crate::protocol::wire::schema::{self, consume, queues};
use crate::protocol::wire::text::short;

pub(crate) trait Replace: schema::Layout {}
impl Replace for queues::Binding {}
impl Replace for consume::Layout {}

pub(crate) struct Patch<'a, L: Replace> {
    pub(super) fields: [Option<short::Short<'a>>; schema::MAX_FIELDS],
    layout: marker::PhantomData<fn() -> L>,
}

impl<L: Replace> Default for Patch<'_, L> {
    fn default() -> Self {
        Self {
            fields: [None; schema::MAX_FIELDS],
            layout: marker::PhantomData,
        }
    }
}

impl<'a, L: Replace> Patch<'a, L> {
    pub(crate) fn with<const INDEX: usize>(
        mut self,
        field: schema::Field<L, INDEX>,
        value: short::Short<'a>,
    ) -> Self {
        const {
            assert!(INDEX < schema::MAX_FIELDS);
            assert!(INDEX < <L::Proof as schema::Proof>::FIELDS);
        };
        self.fields[field.index()] = Some(value);
        self
    }
}
