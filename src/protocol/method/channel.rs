use o3::buffer::resident::Budget;

use crate::failure;
use crate::failure::wire::Fault;
use crate::protocol::wire::text::{fields, resident, short};
use crate::protocol::wire::{reader, schema};
use crate::protocol::{self, class, method, wire};
use crate::state::work::requests;

pub(super) const OPEN: method::Id = method::Id::new(class::CHANNEL, 10);
pub(super) const OPEN_OK: method::Id = method::Id::new(class::CHANNEL, 11);
pub(super) const FLOW: method::Id = method::Id::new(class::CHANNEL, 20);
pub(super) const FLOW_OK: method::Id = method::Id::new(class::CHANNEL, 21);
pub(super) const CLOSE: method::Id = method::Id::new(class::CHANNEL, 40);
pub(super) const CLOSE_OK: method::Id = method::Id::new(class::CHANNEL, 41);

enum CloseText {}

impl CloseText {
    const REPLY: schema::Field<Self, 0> = schema::Field::new();
}

pub struct Open;

impl method::Spec for Open {
    const ID: method::Id = OPEN;
}

impl method::Args for Open {
    fn write_args<S: wire::Put>(&self, out: &mut S) {
        out.put_short(short::Short::EMPTY);
    }
}

impl method::Request for Open {
    type Response = OpenOk;
}

pub struct OpenOk;

impl method::Spec for OpenOk {
    const ID: method::Id = OPEN_OK;
}

impl method::Unit for OpenOk {
    const KIND: method::Kind = method::Kind::Open;
}

impl OpenOk {
    pub(crate) fn read(reader: &mut reader::Reader<'_>) -> Result<Self, fields::Decode> {
        let reserved = reader.long()?;
        if reserved.is_empty() {
            Ok(Self)
        } else {
            Err(failure::Error::Protocol(Fault::Reserved {
                method: OPEN_OK,
                actual: reserved.len(),
            })
            .into())
        }
    }
}

#[derive(Clone, Copy)]
pub struct Flow {
    pub active: bool,
}

impl method::Spec for Flow {
    const ID: method::Id = FLOW;
}

impl Flow {
    pub(crate) fn read(reader: &mut reader::Reader<'_>) -> Result<Self, fields::Decode> {
        Ok(Self {
            active: reader.read::<u8>()? & 1 == 1,
        })
    }
}

impl method::Args for Flow {
    fn write_args<S: wire::Put>(&self, out: &mut S) {
        out.push(u8::from(self.active));
    }
}

impl method::Request for Flow {
    type Response = FlowOk;
}

impl<'d> requests::Source<'d> for Flow {
    type Policy<const ID: u8> = requests::Plain;

    type Output<'o, 'r: 'o, 'c: 'r, 'b: 'c, const ID: u8>
        = bool
    where
        'd: 'b;
}

#[derive(Clone, Copy)]
pub struct FlowOk {
    pub active: bool,
}

impl method::Spec for FlowOk {
    const ID: method::Id = FLOW_OK;
}

impl method::Args for FlowOk {
    fn write_args<S: wire::Put>(&self, out: &mut S) {
        out.push(u8::from(self.active));
    }
}

impl method::Reply for FlowOk {
    const KIND: method::Kind = method::Kind::FlowOk;
    type Output<'c, 'b: 'c, 'd: 'b, Consumer> = bool;

    fn project<'c, 'b: 'c, 'd: 'b, Consumer>(
        reply: protocol::Response<'c, 'b, 'd, Consumer>,
    ) -> Result<bool, failure::Error> {
        match reply {
            protocol::Response::FlowOk(active) => Ok(active),
            reply => Err(failure::Error::Protocol(Fault::Response {
                expected: Self::KIND,
                actual: reply.kind(),
            })),
        }
    }
}

pub struct Close<'d> {
    pub reply_code: u16,
    pub reply_text: resident::Exact<'d>,
    pub class_id: u16,
    pub method_id: u16,
}

impl method::Spec for Close<'_> {
    const ID: method::Id = CLOSE;
}

impl<'d> Close<'d> {
    pub(crate) fn retain<'input>(
        payload: &'input [u8],
        budget: &Budget<'d>,
    ) -> Result<Self, failure::Error> {
        let ((code, class, method), text) =
            fields::Decoder::<CloseText>::retain(payload, budget, |mut decoder| {
                let code = decoder.read::<u16>()?;
                let (text, mut decoder) = decoder.short(CloseText::REPLY)?;
                let class = decoder.read::<u16>()?;
                let method = decoder.read::<u16>()?;
                Ok((((code, class, method), text), decoder))
            })?;
        Ok(Self {
            reply_code: code,
            reply_text: text,
            class_id: class,
            method_id: method,
        })
    }
}

impl method::Args for Close<'_> {
    fn write_args<S: wire::Put>(&self, out: &mut S) {
        out.put_u16(self.reply_code);
        out.put_short(short::Short::from(&self.reply_text));
        out.put_u16(self.class_id);
        out.put_u16(self.method_id);
    }
}

impl method::Request for Close<'_> {
    type Response = CloseOk;
}

#[doc(hidden)]
pub struct CloseRef<'a> {
    pub reply_code: u16,
    pub reply_text: short::Short<'a>,
    pub class_id: u16,
    pub method_id: u16,
}

impl method::Spec for CloseRef<'_> {
    const ID: method::Id = CLOSE;
}

impl method::Args for CloseRef<'_> {
    fn write_args<S: wire::Put>(&self, out: &mut S) {
        out.put_u16(self.reply_code);
        out.put_short(self.reply_text);
        out.put_u16(self.class_id);
        out.put_u16(self.method_id);
    }
}

impl method::Request for CloseRef<'_> {
    type Response = CloseOk;
}

pub struct CloseOk;

impl method::Spec for CloseOk {
    const ID: method::Id = CLOSE_OK;
}

impl method::Unit for CloseOk {
    const KIND: method::Kind = method::Kind::CloseOk;
}

impl method::Encode for CloseOk {}
