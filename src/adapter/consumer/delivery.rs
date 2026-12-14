use std::num;

use crate::adapter::channel::receipt::Receipt;
use crate::adapter::conn;
use crate::adapter::consumer::{Mode, Origin, Settle};
use crate::failure;
use crate::message::ack::{self, Disposition};
use crate::message::content::{Body, DeliveryText, Properties};
use crate::protocol::method::{Finish, pulls};
use crate::service::content::pending::Lease;

pub struct Delivery<
    'o,
    'r: 'o,
    'c: 'r,
    'b: 'c,
    'd: 'b,
    const ID: u8,
    M: Mode = ack::Manual,
    Count = (),
> {
    content: Lease<'c, 'b, 'd>,
    source: M::Source<'o, 'r, 'c, 'b, 'd, ID>,
    count: Count,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8, M: Mode, Count> Delivery<'o, 'r, 'c, 'b, 'd, ID, M, Count> {
    pub(super) fn new(
        item: Lease<'c, 'b, 'd>,
        origin: Origin<'o, 'r, 'c, 'b, 'd, ID>,
        count: Count,
    ) -> Self {
        Self {
            content: item,
            source: M::bind(origin),
            count,
        }
    }

    pub fn delivery_tag(&self) -> num::NonZero<u64> {
        self.content.delivery_tag()
    }

    pub fn is_repeat(&self) -> bool {
        self.content.is_repeat()
    }

    pub fn exchange(&self) -> &str {
        self.content.delivery_str(DeliveryText::EXCHANGE)
    }

    pub fn routing_key(&self) -> &str {
        self.content.delivery_str(DeliveryText::ROUTING_KEY)
    }

    pub fn properties(&self) -> Properties<'_, 'd> {
        self.content.properties()
    }

    pub fn body(&self) -> Body<'_, 'b, 'd> {
        Body::new(&self.content)
    }

    /// Releases the payload lease without settling its delivery tag.
    pub fn release(self) {
        drop(self);
    }
}

impl<const ID: u8, M: Mode> Delivery<'_, '_, '_, '_, '_, ID, M> {
    pub fn consumer_tag(&self) -> &str {
        self.content.consumer_tag()
    }
}

impl<const ID: u8, M: Mode> Delivery<'_, '_, '_, '_, '_, ID, M, u32> {
    pub const fn remaining(&self) -> u32 {
        self.count
    }
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8, M: Mode>
    Finish<Option<pulls::Message<'c, 'b, 'd>>, Receipt<'o, 'r, 'c, 'b, 'd, ID>>
    for Option<Delivery<'o, 'r, 'c, 'b, 'd, ID, M, u32>>
{
    fn finish(
        input: Option<pulls::Message<'c, 'b, 'd>>,
        receipt: Receipt<'o, 'r, 'c, 'b, 'd, ID>,
    ) -> Result<Self, failure::Error> {
        Ok(input.map(|message| Delivery::new(message.content, Origin(receipt), message.count)))
    }
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8, Count> Delivery<'o, 'r, 'c, 'b, 'd, ID, ack::Manual, Count> {
    pub fn epoch(&self) -> conn::Epoch<'d, ID> {
        self.source.0.ready.epoch()
    }

    pub fn settle(self, kind: Disposition) -> Settle<'o, 'r, 'c, 'b, 'd, ID> {
        let Self {
            content, source, ..
        } = self;
        let tag = content.delivery_tag();
        drop(content);
        Settle::new(source, tag, kind)
    }
}

const _: () = {
    assert!(
        size_of::<Delivery<'static, 'static, 'static, 'static, 'static, 0, ack::Manual>>()
            == 5 * size_of::<usize>()
    );
    assert!(
        size_of::<Delivery<'static, 'static, 'static, 'static, 'static, 0, ack::Auto>>()
            == size_of::<usize>()
    );
};
