use o3::buffer::{resident, storage::Shared};
use o3::depot::arena::pool;
use o3::mem::{self, lease};

use crate::message::field::view;
use crate::message::{content, property};
use crate::protocol::wire::text::fields;
use crate::service::content::payload;
use crate::service::content::pending::Schema;
use crate::service::content::wait::{release, wake};

pub(super) struct Content<'b, 'd> {
    pub(super) properties: property::Properties<Shared<resident::State<'d>>, view::TableSpan>,
    pub(super) resident: bool,
    pub(super) body: payload::Payload<'b, 'd>,
}

#[repr(C)]
pub(super) struct Entry<'b, 'd, K: Schema = content::DeliveryText> {
    wake: Option<wake::Wake<'b, 'd>>,
    pub(super) header: K::Header,
    pub(super) text: fields::Packed<K>,
}

impl<K: Schema> Entry<'_, '_, K> {
    fn released(&self, resident: bool, body: Option<payload::Release>) {
        if let Some(wake) = self.wake {
            wake.released(release::Release::entry(K::ENTRY, resident, body));
        }
    }
}

const _: () = assert!(
    size_of::<Option<Content<'static, 'static>>>()
        <= size_of::<(
            Option<property::Properties<Shared<resident::State<'static>>, view::TableSpan>>,
            bool,
            Option<payload::Payload<'static, 'static>>,
        )>()
);

impl<K: Schema> Default for Entry<'_, '_, K> {
    fn default() -> Self {
        Self {
            wake: None,
            header: K::EMPTY,
            text: fields::Packed::default(),
        }
    }
}

type Empty<'c, 'b, 'd, K> =
    pool::raw::Unique<'c, mem::raw::Storage<Content<'b, 'd>, Entry<'b, 'd, K>>>;
type Filled<'c, 'b, 'd, K> = pool::raw::Filled<'c, Content<'b, 'd>, Entry<'b, 'd, K>>;

struct Release<T>(T);

impl<K: Schema> mem::Return for Release<Empty<'_, '_, '_, K>> {
    type Item = ();

    fn return_item(self, (): ()) {
        self.0.get().get_ref().metadata().released(false, None);
    }
}

impl<K: Schema> mem::Return for Release<Filled<'_, '_, '_, K>> {
    type Item = ();

    fn return_item(self, (): ()) {
        let resident = self.0.resident;
        let body = self.0.body.release();
        let slot = self.0.clear();
        slot.get()
            .get_ref()
            .metadata()
            .released(resident, Some(body));
    }
}

#[repr(transparent)]
pub(super) struct Slot<'c, 'b, 'd, K: Schema = content::DeliveryText>(
    mem::Lease<Release<Empty<'c, 'b, 'd, K>>, lease::Open>,
);

#[repr(transparent)]
pub(super) struct Active<'c, 'b, 'd, K: Schema = content::DeliveryText>(
    mem::Lease<Release<Filled<'c, 'b, 'd, K>>, lease::Open>,
);

impl<'c, 'b, 'd, K: Schema> Slot<'c, 'b, 'd, K> {
    pub(super) fn bind(
        mut slot: Empty<'c, 'b, 'd, K>,
        wake: wake::Wake<'b, 'd>,
        header: K::Header,
        text: &fields::View<'_, K, 3>,
    ) -> Self {
        let entry = slot.get_mut().get_mut().metadata_mut();
        entry.wake = Some(wake);
        entry.header = header;
        entry.text.copy_from(text);
        Self(mem::Lease::open(Release(slot), ()))
    }

    pub(super) fn fill(self, value: Content<'b, 'd>) -> Active<'c, 'b, 'd, K> {
        let (Release(slot), ()) = self.0.into_parts();
        Active(mem::Lease::open(
            Release(pool::raw::Filled::new(slot, value)),
            (),
        ))
    }
}

impl<'c, 'b, 'd, K: Schema> Active<'c, 'b, 'd, K> {
    pub(super) fn get(&self) -> &Filled<'c, 'b, 'd, K> {
        &self.0.sink().0
    }

    pub(super) fn get_mut(&mut self) -> &mut Content<'b, 'd> {
        let (Release(value), ()) = self.0.parts_mut();
        value
    }
}
