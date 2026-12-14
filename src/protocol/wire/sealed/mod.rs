use std::{marker, mem};

use o3::buffer::{resident::Budget, storage::text::packed};
use o3::mem::rc;

use crate::failure::{self, wire::Allocation, wire::Fault};
use crate::protocol::wire::Put;
use crate::protocol::wire::schema::queues::Declaration;
use crate::protocol::wire::schema::{self, Proof as _, queues};
use crate::protocol::wire::text::{resident, short};

mod patch;
pub(crate) use patch::Patch;
use patch::Replace;

pub(crate) struct Encoded<'a, L: schema::Layout> {
    prefix: &'a [u8],
    tail: &'a [u8],
    suffix: &'a [u8],
    layout: marker::PhantomData<fn() -> L>,
}

pub(crate) struct Stored<'d, L: schema::Layout, const N: usize> {
    record: packed::Record<'d, N>,
    layout: marker::PhantomData<fn() -> L>,
}

impl<'a, L: schema::Layout> Encoded<'a, L> {
    pub(in crate::protocol::wire) fn new(bytes: &'a [u8], proof: L::Proof) -> Result<Self, Fault> {
        let suffix = proof.suffix(bytes)?;
        let mut prefix = &[][..];
        let mut tail = bytes;
        let mut last = 0usize;
        for (field, offset) in proof.offsets().iter().enumerate() {
            let start = offset.get() as usize;
            let Some(&length) = bytes.get(start) else {
                return Err(Fault::EncodedField {
                    field: field as u8,
                    offset: offset.get(),
                    length: 0,
                    available: bytes.len(),
                });
            };
            let end = start + 1 + usize::from(length);
            let Some(rest) = bytes.get(end..) else {
                return Err(Fault::EncodedField {
                    field: field as u8,
                    offset: offset.get(),
                    length,
                    available: bytes.len(),
                });
            };
            if field == 0 {
                prefix = &bytes[..start];
            } else if start != last {
                return Err(Fault::EncodedOrder {
                    field: field as u8,
                    previous: last,
                    actual: offset.get(),
                });
            }
            last = end;
            tail = rest;
        }
        Ok(Self {
            prefix,
            tail,
            suffix,
            layout: marker::PhantomData,
        })
    }

    fn store<'d, const N: usize>(
        self,
        budget: &Budget<'d>,
        fields: [short::Short<'_>; N],
    ) -> Result<Stored<'d, L, N>, failure::Error> {
        const { assert!(N == <L::Proof as schema::Proof>::FIELDS) }
        let fields = fields.map(short::Short::bounded);
        let record = packed::Record::try_copy(*budget, self.prefix, fields, self.tail)
            .map_err(|cause| failure::Error::resident(Allocation::Topology, cause))?;
        Ok(Stored {
            record,
            layout: self.layout,
        })
    }

    pub(crate) fn capture<'d, const N: usize>(
        self,
        budget: &Budget<'d>,
        fields: [short::Short<'_>; N],
    ) -> Result<Stored<'d, L, N>, failure::Error> {
        const { assert!(N > 1) }
        self.store(budget, fields)
    }
}

impl Encoded<'_, Declaration> {
    pub(crate) fn declare<'d>(
        self,
        budget: &Budget<'d>,
        name: short::Name<'_>,
    ) -> Result<Stored<'d, Declaration, 1>, failure::Error> {
        self.store(budget, [name.into()])
    }
}

impl<L: schema::Layout<Proof = schema::Identity<3>>> Encoded<'_, L> {
    pub(crate) fn suffix(&self) -> &[u8] {
        self.suffix
    }
}

impl<'d, L: schema::Layout, const N: usize> Stored<'d, L, N> {
    pub(in crate::protocol) fn as_slice(&self) -> &[u8] {
        self.record.as_slice()
    }

    pub(crate) fn field<const I: usize>(&self, _: schema::Field<L, I>) -> short::Short<'_> {
        short::Short::record(self.record.field::<I>())
    }

    pub(crate) fn try_field<'b, const I: usize>(
        &self,
        _: schema::Field<L, I>,
    ) -> Result<resident::Short<'b, 'd>, rc::Error> {
        self.record.try_field::<I>().map(resident::Short::capsule)
    }
}

impl Stored<'_, Declaration, 1> {
    pub(crate) fn name(&self) -> short::Name<'_> {
        short::Name::record(self.field(Declaration::QUEUE))
    }
}

impl<L: schema::Layout<Proof = schema::Identity<3>>> Stored<'_, L, 3> {
    pub(in crate::protocol) fn tail(&self) -> &[u8] {
        self.record.tail()
    }
}

impl<L: Replace, const N: usize> Stored<'_, L, N> {
    pub(crate) fn write_with<S: Put>(&self, out: &mut S, patch: Patch<'_, L>) {
        let bytes = self.as_slice();
        let mut copied = 0usize;
        for (&offset, value) in self.record.offsets().iter().zip(patch.fields) {
            let Some(value) = value else {
                continue;
            };
            let tag = offset as usize;
            let end = tag + 1 + usize::from(bytes[tag]);
            if value.value().as_bytes() == &bytes[tag + 1..end] {
                continue;
            }
            out.extend(&bytes[copied..tag]);
            out.put_short(value);
            copied = end;
        }
        out.extend(&bytes[copied..]);
    }
}

const _: () = {
    assert!(mem::size_of::<Stored<'_, Declaration, 1>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Stored<'_, queues::Binding, 3>>() == 3 * mem::size_of::<usize>());
};
