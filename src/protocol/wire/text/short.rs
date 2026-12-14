use std::{hash, mem};

use o3::{
    alloc,
    buffer::{
        bytes::bounded::Text,
        resident::Budget,
        storage::{
            self, Str,
            text::{Fields, Terminated, packed},
        },
    },
};

use crate::failure::{self, wire};
use crate::protocol::wire::text::resident;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Length { actual: usize },
    Nul { offset: usize },
}

impl Error {
    fn into_error(self, kind: Resource, max: usize) -> failure::Error {
        match self {
            Self::Length { actual } => kind.too_long(actual, max),
            Self::Nul { offset } => failure::Error::Protocol(wire::Fault::TextNul {
                kind: kind.encoding(),
                offset,
            }),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Short<'a>(Text<'a, 255>);

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Name<'a>(Text<'a, 127>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Resource {
    Short,
    Queue,
    Exchange,
    VirtualHost,
    BrokerQueue,
    BrokerConsumer,
}

impl Resource {
    const fn encoding(self) -> wire::Encoding {
        match self {
            Self::Short => wire::Encoding::Short,
            Self::Queue => wire::Encoding::Queue,
            Self::Exchange => wire::Encoding::Exchange,
            Self::VirtualHost => wire::Encoding::VirtualHost,
            Self::BrokerQueue => wire::Encoding::BrokerQueue,
            Self::BrokerConsumer => wire::Encoding::BrokerConsumer,
        }
    }

    fn too_long(self, len: usize, max: usize) -> failure::Error {
        failure::Error::Encoding(wire::Encode::Length {
            kind: self.encoding(),
            actual: len,
            max,
        })
    }

    fn allocation(self, error: alloc::Exhausted) -> failure::Error {
        let target = match self {
            Self::Short => wire::Allocation::Short,
            Self::Queue => wire::Allocation::Queue,
            Self::Exchange => wire::Allocation::Exchange,
            Self::VirtualHost => wire::Allocation::VirtualHost,
            Self::BrokerQueue => wire::Allocation::BrokerQueue,
            Self::BrokerConsumer => wire::Allocation::BrokerConsumer,
        };
        failure::Error::storage(target, error.into())
    }
}

const fn checked<const N: usize>(value: &str) -> Result<Text<'_, N>, Error> {
    let Some(text) = Text::try_str(value) else {
        return Err(Error::Length {
            actual: value.len(),
        });
    };
    if let Err(offset) = Terminated::try_part(value.as_bytes()) {
        return Err(Error::Nul { offset });
    }
    Ok(text)
}

pub(super) fn admitted<const N: usize>(value: &str) -> Text<'_, N> {
    let Some(value) = Text::try_str(value) else {
        unreachable!("short")
    };
    value
}

pub(crate) struct InlineName(packed::Inline<127>);

impl InlineName {
    pub(crate) const EMPTY: Self = Self(packed::Inline::EMPTY);

    pub(crate) fn assign(&mut self, value: Name<'_>) {
        self.0.assign(value.0);
    }

    pub(crate) fn name(&self) -> Name<'_> {
        Name(Text::from(&self.0))
    }
}

impl<'a> Short<'a> {
    pub const EMPTY: Self = Self(Name::EMPTY.0.widen());

    pub(in crate::protocol::wire) const fn bounded(self) -> Text<'a, 255> {
        self.0
    }

    pub(in crate::protocol::wire) const fn record(value: Text<'a, 255>) -> Self {
        Self(value)
    }

    pub fn new(value: &'a str) -> Result<Self, failure::Error> {
        Self::try_new(value).map_err(|error| error.into_error(Resource::Short, u8::MAX as usize))
    }

    pub const fn try_new(value: &'a str) -> Result<Self, Error> {
        match checked(value) {
            Ok(text) => Ok(Self(text)),
            Err(error) => Err(error),
        }
    }

    pub fn resource(value: &'a str, kind: Resource) -> Result<Name<'a>, failure::Error> {
        checked(value)
            .map(Name)
            .map_err(|error| error.into_error(kind, 127))
    }

    pub fn value(self) -> &'a str {
        self.0.as_str()
    }

    pub fn as_str(&self) -> &'a str {
        self.0.as_str()
    }

    pub fn len(self) -> u8 {
        self.value().len() as u8
    }

    pub fn is_empty(self) -> bool {
        self.value().is_empty()
    }
}

impl<'a> Name<'a> {
    pub const EMPTY: Self = Self(crate::short_literal!(checked("")));

    pub(in crate::protocol::wire) fn record(value: Short<'a>) -> Self {
        Self(admitted(value.as_str()))
    }

    pub(in crate::protocol) fn new(
        value: Short<'a>,
        kind: Resource,
    ) -> Result<Self, failure::Error> {
        Text::try_str(value.as_str())
            .map(Self)
            .ok_or_else(|| kind.too_long(usize::from(value.len()), 127))
    }

    pub fn value(self) -> &'a str {
        self.0.as_str()
    }

    pub fn as_str(&self) -> &'a str {
        self.0.as_str()
    }

    pub fn len(self) -> u8 {
        self.value().len() as u8
    }

    pub fn is_empty(self) -> bool {
        self.value().is_empty()
    }
}

impl<'a> From<Name<'a>> for Short<'a> {
    fn from(value: Name<'a>) -> Self {
        Self(value.0.widen())
    }
}

impl<'a> From<&'a resident::Short<'_, '_>> for Short<'a> {
    fn from(value: &'a resident::Short<'_, '_>) -> Self {
        Self(admitted(value.as_ref()))
    }
}

impl<'a> From<&'a resident::Exact<'_>> for Short<'a> {
    fn from(value: &'a resident::Exact<'_>) -> Self {
        Self(admitted(value.as_str()))
    }
}

impl<'a> From<&'a resident::Identity<'_>> for Short<'a> {
    fn from(value: &'a resident::Identity<'_>) -> Self {
        Self(admitted(value.as_str()))
    }
}

const _: () = {
    assert!(std::mem::size_of::<Short<'static>>() == 2 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Name<'static>>() == std::mem::size_of::<Short<'static>>());
};

#[repr(transparent)]
#[derive(Debug)]
pub struct Buf(pub(in crate::protocol::wire::text) Str<storage::Exact>);

impl AsRef<str> for Buf {
    fn as_ref(&self) -> &str {
        self.0.as_str()
    }
}

impl Buf {
    pub fn new(value: impl AsRef<str>) -> Result<Self, failure::Error> {
        Self::try_copy(Short::new(value.as_ref())?, Resource::Short)
    }

    pub fn resource(value: impl AsRef<str>, kind: Resource) -> Result<Self, failure::Error> {
        Self::try_copy(Short::resource(value.as_ref(), kind)?.into(), kind)
    }

    pub(crate) fn try_copy(value: Short<'_>, kind: Resource) -> Result<Self, failure::Error> {
        let bytes = Fields::new([value.bounded()])
            .try_owned()
            .map_err(|error| kind.allocation(error))?;
        Ok(Self(bytes))
    }

    pub fn as_short(&self) -> Short<'_> {
        Short(admitted(self.0.as_str()))
    }
}

impl PartialEq for Buf {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_bytes() == other.0.as_bytes()
    }
}

impl Eq for Buf {}

impl hash::Hash for Buf {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        self.0.as_bytes().hash(state);
    }
}

const _: () = assert!(mem::size_of::<Buf>() == mem::size_of::<storage::Exact>());

pub(crate) struct Field<'d>(resident::Exact<'d>);

impl<'d> Field<'d> {
    pub(crate) fn capture(budget: &Budget<'d>, field: Name<'_>) -> Result<Self, failure::Error> {
        resident::Exact::try_copy(field.into(), wire::Allocation::Topology, budget).map(Self)
    }

    pub(crate) fn value(&self) -> Name<'_> {
        Name(admitted(self.0.as_str()))
    }
}

const _: () = assert!(size_of::<Field<'_>>() == size_of::<resident::Exact<'_>>());
