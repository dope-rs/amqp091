use std::{mem, num, ops};

use o3::buffer::storage::text::{nested, packed, packed::ShortError};
use o3::buffer::{self, storage};
use o3::mem::rc;
use wire::field::Fault;

use crate::failure;
use crate::failure::wire::{self, property};
use crate::message::field::{self, view};
use crate::protocol::class;
use crate::protocol::wire::outputs::Plain;
use crate::protocol::wire::{Put as _, Write, reader};

mod sealed;
pub(crate) mod source;

use sealed::text::Header;
pub use sealed::text::Text;

#[derive(Clone, Copy)]
pub(super) enum Field {
    ContentType,
    ContentEncoding,
    CorrelationId,
    ReplyTo,
    Expiration,
    Id,
    Kind,
    UserId,
    AppId,
    Reserved,
}

pub(super) const TEXT_FIELDS: usize = Field::Reserved as usize + 1;

pub struct Properties<S = storage::Shared, H: Header = field::Table> {
    pub(super) text: Text<S, H>,
    pub(super) delivery_mode: Option<num::NonZero<u8>>,
    pub(super) priority: Option<u8>,
    pub timestamp: Option<u64>,
}

const _: () = {
    assert!(mem::size_of::<Fields<'_>>() == 5 * mem::size_of::<usize>());
    assert!(mem::size_of::<Properties>() == 15 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<Properties<storage::Shared, view::TableSpan>>()
            == 12 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Text<storage::Shared>>()
            == mem::size_of::<(storage::Shared, [u32; TEXT_FIELDS], Option<field::Table>)>()
    );
};

impl<S, H: Header> ops::Deref for Properties<S, H> {
    type Target = Text<S, H>;

    fn deref(&self) -> &Self::Target {
        &self.text
    }
}

impl<S> Properties<S> {
    pub fn headers(&self) -> Option<view::Table<'_>> {
        self.text.0.extra().map(view::Table::owned)
    }
}

impl Properties<storage::Shared, view::TableSpan> {
    pub fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            text: Text(self.text.0.try_clone()?),
            delivery_mode: self.delivery_mode,
            priority: self.priority,
            timestamp: self.timestamp,
        })
    }
}

struct Fields<'a>(packed::Scan<'a, TEXT_FIELDS, nested::Span<view::TableSpan>>);

pub(super) fn short(start: usize, error: ShortError) -> failure::Error {
    let error = match error {
        ShortError::Read {
            offset,
            requested: count,
            remaining: left,
        } => reader::Error::Read {
            offset,
            requested: count,
            remaining: left,
        },
        ShortError::Utf8(error) => reader::Error::Utf8 { offset: 1, error },
        ShortError::Nul(offset) => {
            return failure::Error::Protocol(wire::Fault::TextNul {
                kind: wire::Encoding::Short,
                offset,
            });
        }
        ShortError::Offset(start) => {
            return failure::Error::Field(Fault::Text {
                start,
                max: u32::MAX as usize,
            });
        }
    };
    failure::Error::Field(Fault::Read(reader::Fault {
        offset: start,
        error,
    }))
}

impl<'a> Fields<'a> {
    fn try_read<const N: usize>(&mut self) -> Result<[u8; N], failure::Error> {
        let Some(bytes) = self.0.take() else {
            return Err(failure::Error::Field(Fault::Read(reader::Fault {
                offset: self.0.offset(),
                error: reader::Error::Read {
                    offset: 0,
                    requested: N,
                    remaining: self.0.remaining(),
                },
            })));
        };
        Ok(*bytes)
    }

    fn try_short<const I: usize>(&mut self) -> Result<&'a str, failure::Error> {
        self.0
            .try_short::<I>()
            .map_err(|error| short(self.0.offset(), error))
    }

    fn finish(self) -> Result<(), failure::Error> {
        let left = self.0.remaining();
        if left == 0 {
            Ok(())
        } else {
            Err(failure::Error::Protocol(wire::Fault::Property(
                property::Fault::Trailing {
                    offset: self.0.offset(),
                    remaining: left,
                },
            )))
        }
    }
}

impl Default for Properties {
    fn default() -> Self {
        Self {
            text: Text(packed::Records::new(storage::Shared::new())),
            delivery_mode: None,
            priority: None,
            timestamp: None,
        }
    }
}

pub(super) fn try_delivery_mode(mode: u8) -> Result<num::NonZero<u8>, failure::Error> {
    match num::NonZero::new(mode) {
        Some(mode) if mode.get() <= 2 => Ok(mode),
        _ => Err(failure::Error::Protocol(wire::Fault::Property(
            property::Fault::DeliveryMode { actual: mode },
        ))),
    }
}

pub(super) fn try_priority(priority: u8) -> Result<u8, failure::Error> {
    match priority {
        0..=9 => Ok(priority),
        actual => Err(failure::Error::Protocol(wire::Fault::Property(
            property::Fault::Priority { actual, max: 9 },
        ))),
    }
}

impl<S, H: Header> Properties<S, H> {
    pub const fn delivery(&self) -> Option<u8> {
        match self.delivery_mode {
            Some(mode) => Some(mode.get()),
            None => None,
        }
    }

    pub const fn priority(&self) -> Option<u8> {
        self.priority
    }
}

impl Properties {
    pub(super) const FLAG_CONTENT_TYPE: u16 = 1 << 15;
    pub(super) const FLAG_CONTENT_ENCODING: u16 = 1 << 14;
    pub(super) const FLAG_HEADERS: u16 = 1 << 13;
    pub(super) const FLAG_DELIVERY_MODE: u16 = 1 << 12;
    pub(super) const FLAG_PRIORITY: u16 = 1 << 11;
    pub(super) const FLAG_CORRELATION_ID: u16 = 1 << 10;
    pub(super) const FLAG_REPLY_TO: u16 = 1 << 9;
    pub(super) const FLAG_EXPIRATION: u16 = 1 << 8;
    pub(super) const FLAG_MESSAGE_ID: u16 = 1 << 7;
    pub(super) const FLAG_TIMESTAMP: u16 = 1 << 6;
    pub(super) const FLAG_TYPE: u16 = 1 << 5;
    pub(super) const FLAG_USER_ID: u16 = 1 << 4;
    pub(super) const FLAG_APP_ID: u16 = 1 << 3;
    pub(super) const FLAG_RESERVED: u16 = 1 << 2;
    pub(super) const KNOWN_FLAGS: u16 = Self::FLAG_CONTENT_TYPE
        | Self::FLAG_CONTENT_ENCODING
        | Self::FLAG_HEADERS
        | Self::FLAG_DELIVERY_MODE
        | Self::FLAG_PRIORITY
        | Self::FLAG_CORRELATION_ID
        | Self::FLAG_REPLY_TO
        | Self::FLAG_EXPIRATION
        | Self::FLAG_MESSAGE_ID
        | Self::FLAG_TIMESTAMP
        | Self::FLAG_TYPE
        | Self::FLAG_USER_ID
        | Self::FLAG_APP_ID
        | Self::FLAG_RESERVED;

    pub(crate) fn decode<S: buffer::raw::Source>(
        flags: u16,
        text: S,
    ) -> Result<Properties<S, view::TableSpan>, failure::Error> {
        if flags & !Self::KNOWN_FLAGS != 0 {
            return Err(failure::Error::Protocol(wire::Fault::Property(
                property::Fault::Flags {
                    actual: flags,
                    allowed: Self::KNOWN_FLAGS,
                },
            )));
        }
        let mut decoded = Properties::<S, view::TableSpan> {
            text: Text(packed::Records::new(text)),
            delivery_mode: None,
            priority: None,
            timestamp: None,
        };
        let mut input = Fields(decoded.text.0.scan());
        if flags & Self::FLAG_CONTENT_TYPE != 0 {
            input.try_short::<{ Field::ContentType as usize }>()?;
        }
        if flags & Self::FLAG_CONTENT_ENCODING != 0 {
            input.try_short::<{ Field::ContentEncoding as usize }>()?;
        }
        if flags & Self::FLAG_HEADERS != 0 {
            view::try_table(&mut input.0)?;
        }
        if flags & Self::FLAG_DELIVERY_MODE != 0 {
            decoded.delivery_mode = Some(try_delivery_mode(u8::from_be_bytes(input.try_read()?))?);
        }
        if flags & Self::FLAG_PRIORITY != 0 {
            decoded.priority = Some(try_priority(u8::from_be_bytes(input.try_read()?))?);
        }
        if flags & Self::FLAG_CORRELATION_ID != 0 {
            input.try_short::<{ Field::CorrelationId as usize }>()?;
        }
        if flags & Self::FLAG_REPLY_TO != 0 {
            input.try_short::<{ Field::ReplyTo as usize }>()?;
        }
        if flags & Self::FLAG_EXPIRATION != 0 {
            input.try_short::<{ Field::Expiration as usize }>()?;
        }
        if flags & Self::FLAG_MESSAGE_ID != 0 {
            input.try_short::<{ Field::Id as usize }>()?;
        }
        if flags & Self::FLAG_TIMESTAMP != 0 {
            decoded.timestamp = Some(u64::from_be_bytes(input.try_read()?));
        }
        if flags & Self::FLAG_TYPE != 0 {
            input.try_short::<{ Field::Kind as usize }>()?;
        }
        if flags & Self::FLAG_USER_ID != 0 {
            input.try_short::<{ Field::UserId as usize }>()?;
        }
        if flags & Self::FLAG_APP_ID != 0 {
            input.try_short::<{ Field::AppId as usize }>()?;
        }
        if flags & Self::FLAG_RESERVED != 0 {
            let value = input.try_short::<{ Field::Reserved as usize }>()?;
            if !value.is_empty() {
                return Err(failure::Error::Protocol(wire::Fault::Property(
                    property::Fault::Reserved {
                        actual: value.len(),
                    },
                )));
            }
        }
        input.finish()?;
        Ok(decoded)
    }
}

impl Properties {
    fn flags(&self) -> u16 {
        let mut f = 0u16;
        if self.text.0.contains(Field::ContentType as usize) {
            f |= Properties::FLAG_CONTENT_TYPE;
        }
        if self.text.0.contains(Field::ContentEncoding as usize) {
            f |= Properties::FLAG_CONTENT_ENCODING;
        }
        if self.text.0.extra().is_some() {
            f |= Properties::FLAG_HEADERS;
        }
        if self.delivery_mode.is_some() {
            f |= Properties::FLAG_DELIVERY_MODE;
        }
        if self.priority.is_some() {
            f |= Properties::FLAG_PRIORITY;
        }
        if self.text.0.contains(Field::CorrelationId as usize) {
            f |= Properties::FLAG_CORRELATION_ID;
        }
        if self.text.0.contains(Field::ReplyTo as usize) {
            f |= Properties::FLAG_REPLY_TO;
        }
        if self.text.0.contains(Field::Expiration as usize) {
            f |= Properties::FLAG_EXPIRATION;
        }
        if self.text.0.contains(Field::Id as usize) {
            f |= Properties::FLAG_MESSAGE_ID;
        }
        if self.timestamp.is_some() {
            f |= Properties::FLAG_TIMESTAMP;
        }
        if self.text.0.contains(Field::Kind as usize) {
            f |= Properties::FLAG_TYPE;
        }
        if self.text.0.contains(Field::UserId as usize) {
            f |= Properties::FLAG_USER_ID;
        }
        if self.text.0.contains(Field::AppId as usize) {
            f |= Properties::FLAG_APP_ID;
        }
        if self.text.0.contains(Field::Reserved as usize) {
            f |= Properties::FLAG_RESERVED;
        }
        f
    }

    pub(crate) fn encoded_len(&self) -> u64 {
        let text = self.text.0.as_slice().len() as u64;
        let headers = self
            .text
            .0
            .extra()
            .map_or(0, |table| 4 + u64::from(table.encoded_len()));
        let octets = u64::from(self.delivery_mode.is_some()) + u64::from(self.priority.is_some());
        2 + 2 + 8 + 2 + text + headers + octets + u64::from(self.timestamp.is_some()) * 8
    }

    pub(crate) fn encode<W: Write>(&self, out: &mut W, size: u64) {
        let mut out = Plain::new(out);
        let out = &mut out;
        out.put_u16(class::BASIC.get());
        out.put_u16(0);
        out.put_u64(size);
        let flags = self.flags();
        out.put_u16(flags);
        if flags == 0 {
            return;
        }
        self.text.encode(Field::ContentType, out);
        self.text.encode(Field::ContentEncoding, out);
        if let Some(t) = self.text.0.extra() {
            t.encode(out);
        }
        if let Some(v) = self.delivery_mode {
            out.put_u8(v.get());
        }
        if let Some(v) = self.priority {
            out.put_u8(v);
        }
        self.text.encode(Field::CorrelationId, out);
        self.text.encode(Field::ReplyTo, out);
        self.text.encode(Field::Expiration, out);
        self.text.encode(Field::Id, out);
        if let Some(v) = self.timestamp {
            out.put_u64(v);
        }
        self.text.encode(Field::Kind, out);
        self.text.encode(Field::UserId, out);
        self.text.encode(Field::AppId, out);
        self.text.encode(Field::Reserved, out);
    }
}
