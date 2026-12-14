pub(crate) use field::Field;

use crate::failure::wire::Fault;

mod field;

pub(crate) mod consume;
pub(crate) mod exchange;
pub(crate) mod queues;
pub(crate) mod resource;

pub(crate) const MAX_FIELDS: usize = 3;

#[derive(Clone, Copy, Default)]
pub(crate) struct Offset(u32);

impl Offset {
    pub(crate) const fn new(value: u32) -> Self {
        Self(value)
    }

    pub(crate) const fn get(self) -> u32 {
        self.0
    }
}

pub(crate) trait Proof: Copy {
    const FIELDS: usize;

    fn offsets(&self) -> &[Offset];

    fn suffix<'a>(&self, _: &'a [u8]) -> Result<&'a [u8], Fault> {
        Ok(&[])
    }
}

impl<const N: usize> Proof for [Offset; N] {
    const FIELDS: usize = N;

    fn offsets(&self) -> &[Offset] {
        self
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Identity<const N: usize> {
    offsets: [Offset; N],
    start: Offset,
}

impl<const N: usize> Identity<N> {
    pub(in crate::protocol::wire) const fn new(offsets: [Offset; N], start: Offset) -> Self {
        Self { offsets, start }
    }
}

impl<const N: usize> Proof for Identity<N> {
    const FIELDS: usize = N;

    fn offsets(&self) -> &[Offset] {
        &self.offsets
    }

    fn suffix<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8], Fault> {
        bytes
            .get(self.start.get() as usize..)
            .ok_or(Fault::EncodedSuffix {
                offset: self.start.get(),
                available: bytes.len(),
            })
    }
}

pub(crate) trait Append<T> {
    type Next;

    const LEN: usize;

    fn append(self, value: T) -> Self::Next;
}

impl<T> Append<T> for [T; 0] {
    type Next = [T; 1];

    const LEN: usize = 0;

    fn append(self, value: T) -> Self::Next {
        [value]
    }
}

impl<T> Append<T> for [T; 1] {
    type Next = [T; 2];

    const LEN: usize = 1;

    fn append(self, value: T) -> Self::Next {
        let [first] = self;
        [first, value]
    }
}

impl<T> Append<T> for [T; 2] {
    type Next = [T; 3];

    const LEN: usize = 2;

    fn append(self, value: T) -> Self::Next {
        let [first, second] = self;
        [first, second, value]
    }
}

pub(crate) trait Layout {
    type Proof: Proof;
}

#[derive(Clone, Copy)]
pub(crate) struct Empty;

impl Layout for Empty {
    type Proof = [Offset; 0];
}

const _: () = assert!(std::mem::size_of::<<Empty as Layout>::Proof>() == 0);
const _: () = assert!(std::mem::size_of::<<queues::Declaration as Layout>::Proof>() == 4);
const _: () = assert!(std::mem::size_of::<<exchange::Declare as Layout>::Proof>() == 8);
const _: () = assert!(std::mem::size_of::<<queues::Binding as Layout>::Proof>() == 16);
