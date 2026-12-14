use std::num;

use crate::message::content;
use crate::protocol::wire::schema;
use crate::service::content::pending::Schema;
use crate::service::content::{entry, payload};

/// Complete content retained under its matching route and frozen slot ownership.
pub(crate) struct Lease<'c, 'b, 'd, K: Schema = content::DeliveryText>(
    pub(super) entry::Active<'c, 'b, 'd, K>,
);

impl Lease<'_, '_, '_, content::DeliveryText> {
    pub(crate) fn delivery_tag(&self) -> num::NonZero<u64> {
        self.0.get().metadata().header.0
    }

    pub(crate) fn consumer_tag(&self) -> &str {
        self.delivery_str(content::DeliveryText::CONSUMER_TAG)
    }

    pub(crate) fn is_repeat(&self) -> bool {
        self.0.get().metadata().header.1
    }

    pub(crate) fn delivery_str<const INDEX: usize>(
        &self,
        field: schema::Field<content::DeliveryText, INDEX>,
    ) -> &str {
        self.0.get().metadata().text.get(field)
    }
}

impl Lease<'_, '_, '_, content::ReturnText> {
    pub(crate) fn reply_code(&self) -> u16 {
        self.0.get().metadata().header
    }

    pub(crate) fn return_text<const INDEX: usize>(
        &self,
        field: schema::Field<content::ReturnText, INDEX>,
    ) -> &str {
        self.0.get().metadata().text.get(field)
    }
}

impl<'b, 'd, K: Schema> Lease<'_, 'b, 'd, K> {
    pub(crate) fn properties(&self) -> content::Properties<'_, 'd> {
        content::Properties::new(&self.0.get().properties)
    }

    pub(crate) fn payload(&self) -> &payload::Payload<'b, 'd> {
        &self.0.get().body
    }
}

const _: () = {
    assert!(size_of::<Lease<'_, '_, '_, content::DeliveryText>>() == size_of::<usize>());
    assert!(size_of::<Option<Lease<'_, '_, '_, content::DeliveryText>>>() == size_of::<usize>());
    assert!(size_of::<Lease<'_, '_, '_, content::ReturnText>>() == size_of::<usize>());
    assert!(size_of::<Option<Lease<'_, '_, '_, content::ReturnText>>>() == size_of::<usize>());
};
