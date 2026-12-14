use o3::buffer::{
    self,
    storage::text::{nested, packed},
};

use crate::message::field::{self, view};
use crate::message::property::{Field, TEXT_FIELDS};
use crate::protocol::wire::Put;

pub trait Header {
    type Stored;
}

impl Header for field::Table {
    type Stored = Option<Self>;
}

impl Header for view::TableSpan {
    type Stored = nested::Span<Self>;
}

pub struct Text<S, H: Header = field::Table>(
    pub(in crate::message) packed::Records<S, TEXT_FIELDS, H::Stored>,
);

impl<S: buffer::raw::Source, H: Header> Text<S, H> {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.as_slice().is_empty()
    }

    pub fn content_type(&self) -> Option<&str> {
        self.0.get(Field::ContentType as usize)
    }

    pub fn encoding(&self) -> Option<&str> {
        self.0.get(Field::ContentEncoding as usize)
    }

    pub fn correlation(&self) -> Option<&str> {
        self.0.get(Field::CorrelationId as usize)
    }

    pub fn reply_to(&self) -> Option<&str> {
        self.0.get(Field::ReplyTo as usize)
    }

    pub fn expiration(&self) -> Option<&str> {
        self.0.get(Field::Expiration as usize)
    }

    pub fn message_id(&self) -> Option<&str> {
        self.0.get(Field::Id as usize)
    }

    pub fn kind(&self) -> Option<&str> {
        self.0.get(Field::Kind as usize)
    }

    pub fn user_id(&self) -> Option<&str> {
        self.0.get(Field::UserId as usize)
    }

    pub fn app_id(&self) -> Option<&str> {
        self.0.get(Field::AppId as usize)
    }

    pub fn reserved(&self) -> Option<&str> {
        self.0.get(Field::Reserved as usize)
    }

    pub(in crate::message::property) fn encode(&self, field: Field, output: &mut impl Put) {
        if let Some(value) = self.0.get(field as usize) {
            output.push(value.len() as u8);
            output.extend(value.as_bytes());
        }
    }
}
