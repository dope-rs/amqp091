use std::num;

use o3::buffer::{bytes::bounded::Text, storage::text::packed::Sparse};

use crate::failure::wire::property::Fault;
use crate::failure::{self, wire};
use crate::message::property::{Field, TEXT_FIELDS};
use crate::message::{field, property};

const CAPACITY: usize = (TEXT_FIELDS - 1) * (u8::MAX as usize + 1) + 1;

#[derive(Default)]
pub struct Builder {
    text: Sparse<TEXT_FIELDS>,
    headers: Option<field::Table>,
    delivery_mode: Option<num::NonZero<u8>>,
    priority: Option<u8>,
    timestamp: Option<u64>,
}

impl Builder {
    fn try_set<const I: usize>(&mut self, value: &str) -> Result<(), failure::Error> {
        if let Some(offset) = value.find('\0') {
            return Err(failure::Error::Protocol(wire::Fault::TextNul {
                kind: wire::Encoding::Short,
                offset,
            }));
        }
        let Some(text) = Text::try_str(value) else {
            return Err(failure::Error::Encoding(wire::Encode::Length {
                kind: wire::Encoding::Short,
                actual: value.len(),
                max: u8::MAX as usize,
            }));
        };
        self.text
            .try_set::<I, CAPACITY>(text)
            .map_err(|error| failure::Error::Allocation {
                target: wire::Allocation::Property,
                error: error.into(),
            })
    }

    pub fn content_type(mut self, value: impl AsRef<str>) -> Result<Self, failure::Error> {
        self.try_set::<{ Field::ContentType as usize }>(value.as_ref())?;
        Ok(self)
    }

    pub fn encoding(mut self, value: impl AsRef<str>) -> Result<Self, failure::Error> {
        self.try_set::<{ Field::ContentEncoding as usize }>(value.as_ref())?;
        Ok(self)
    }

    pub fn correlation(mut self, value: impl AsRef<str>) -> Result<Self, failure::Error> {
        self.try_set::<{ Field::CorrelationId as usize }>(value.as_ref())?;
        Ok(self)
    }

    pub fn reply_to(mut self, value: impl AsRef<str>) -> Result<Self, failure::Error> {
        self.try_set::<{ Field::ReplyTo as usize }>(value.as_ref())?;
        Ok(self)
    }

    pub fn expiration(mut self, value: impl AsRef<str>) -> Result<Self, failure::Error> {
        self.try_set::<{ Field::Expiration as usize }>(value.as_ref())?;
        Ok(self)
    }

    pub fn message_id(mut self, value: impl AsRef<str>) -> Result<Self, failure::Error> {
        self.try_set::<{ Field::Id as usize }>(value.as_ref())?;
        Ok(self)
    }

    pub fn kind(mut self, value: impl AsRef<str>) -> Result<Self, failure::Error> {
        self.try_set::<{ Field::Kind as usize }>(value.as_ref())?;
        Ok(self)
    }

    pub fn user_id(mut self, value: impl AsRef<str>) -> Result<Self, failure::Error> {
        self.try_set::<{ Field::UserId as usize }>(value.as_ref())?;
        Ok(self)
    }

    pub fn app_id(mut self, value: impl AsRef<str>) -> Result<Self, failure::Error> {
        self.try_set::<{ Field::AppId as usize }>(value.as_ref())?;
        Ok(self)
    }

    pub fn reserved(mut self, value: impl AsRef<str>) -> Result<Self, failure::Error> {
        let actual = value.as_ref().len();
        if actual != 0 {
            return Err(failure::Error::Protocol(wire::Fault::Property(
                Fault::Reserved { actual },
            )));
        }
        self.try_set::<{ Field::Reserved as usize }>("")?;
        Ok(self)
    }

    pub fn headers(mut self, headers: field::Table) -> Self {
        self.headers = Some(headers);
        self
    }

    pub fn delivery(mut self, mode: u8) -> Result<Self, failure::Error> {
        self.delivery_mode = Some(property::try_delivery_mode(mode)?);
        Ok(self)
    }

    pub fn priority(mut self, priority: u8) -> Result<Self, failure::Error> {
        self.priority = Some(property::try_priority(priority)?);
        Ok(self)
    }

    pub fn timestamp(mut self, time: u64) -> Self {
        self.timestamp = Some(time);
        self
    }

    pub fn build(self) -> property::Properties {
        property::Properties {
            text: property::Text(self.text.freeze(self.headers)),
            delivery_mode: self.delivery_mode,
            priority: self.priority,
            timestamp: self.timestamp,
        }
    }
}
