use o3::buffer::resident::Budget;

use crate::adapter::consumer;
use crate::failure::{self, wire::Fault};
use crate::message::ack;
use crate::protocol::method::basic;
use crate::protocol::topology::{self, need};
use crate::protocol::wire::text::{fields, short};
use crate::protocol::wire::{self, outputs::Fields, reader, schema};
use crate::protocol::{self, class, method};
use crate::service::content::pending;
use crate::state::work::{self, requests};

pub struct Get<'a, M = ack::Manual> {
    pub queue: short::Name<'a>,
    pub ack: M,
}

impl<M: ack::Mode> method::Spec for Get<'_, M> {
    const ID: method::Id = method::Id::new(class::BASIC, 70);
}

impl<M: ack::Mode> method::Args for Get<'_, M> {
    fn write_args<S: wire::Put>(&self, out: &mut S) {
        out.put_u16(0);
        out.put_name(self.queue);
        out.put_bits([M::NO_ACK]);
    }
}

impl<M: ack::Mode> method::Request for Get<'_, M> {
    type Response = Reply;
}

pub enum Reply {}

impl method::Spec for Reply {
    const ID: method::Id = basic::GET_OK;
}

impl Reply {
    pub(crate) fn empty(reader: &mut reader::Reader<'_>) -> Result<(), fields::Decode> {
        let reserved = reader.short()?;
        if reserved.is_empty() {
            Ok(())
        } else {
            Err(failure::Error::Protocol(Fault::Reserved {
                method: basic::GET_EMPTY,
                actual: reserved.len(),
            })
            .into())
        }
    }
}

pub struct Message<'c, 'b, 'd> {
    pub(crate) content: pending::Lease<'c, 'b, 'd>,
    pub(crate) count: u32,
}

impl method::Reply for Reply {
    const KIND: method::Kind = method::Kind::Get;
    type Output<'c, 'b: 'c, 'd: 'b, Consumer> = Option<Message<'c, 'b, 'd>>;

    fn project<'c, 'b: 'c, 'd: 'b, Consumer>(
        reply: protocol::Response<'c, 'b, 'd, Consumer>,
    ) -> Result<Self::Output<'c, 'b, 'd, Consumer>, failure::Error> {
        match reply {
            protocol::Response::Get(message) => Ok(message),
            reply => Err(failure::Error::Protocol(Fault::Response {
                expected: Self::KIND,
                actual: reply.kind(),
            })),
        }
    }
}

impl<'d, M: consumer::Mode> requests::Source<'d> for Get<'_, M> {
    type Policy<const ID: u8> = requests::Tracked;

    type Output<'o, 'r: 'o, 'c: 'r, 'b: 'c, const ID: u8>
        = Option<consumer::Delivery<'o, 'r, 'c, 'b, 'd, ID, M, u32>>
    where
        'd: 'b;
}

impl<'d, M: ack::Mode, const ID: u8> requests::Capture<'d, ID> for Get<'_, M> {
    type Schema = schema::Empty;

    fn reference(&self) -> Option<short::Name<'_>> {
        Some(self.queue)
    }

    fn record<'a>(
        &self,
        output: Fields<'a, Self::Schema>,
        queue: short::Name<'_>,
    ) -> Fields<'a, Self::Schema> {
        method::Record::record(
            &Get {
                queue,
                ack: self.ack,
            },
            output,
        )
    }

    fn capture<'c, 'b>(
        &self,
        _: wire::Encoded<'_, Self::Schema>,
        _: &Budget<'d>,
        _: &mut topology::State<'_, 'c, 'b, 'd, ID>,
    ) -> Result<work::Admit<'c, 'b, 'd, ID>, failure::Error> {
        Ok(work::Admit::Direct(need::IdentityPlan::None))
    }
}
